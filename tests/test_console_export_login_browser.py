"""Real login script preserves only six typed export destinations, no next URL."""
import os
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')
KINDS=['source-report','source-inventory','project-inventory','wave-manifest','tasks','events']


@pytest.fixture(autouse=True)
def enable_login(monkeypatch):
    from app import main
    monkeypatch.setattr(main, "web_auth_settings", SimpleNamespace(enabled=True))


def open_page(browser, query='', mode='password', locale='en-US'):
    from app import main
    page=browser.new_page(locale=locale, viewport={"width":390,"height":844})
    calls=[]
    def route(request):
        path=urlsplit(request.request.url).path
        if path.startswith('/api/'):
            calls.append((path,request.request.method))
            if path=='/api/auth/me':request.fulfill(status=401,json={});return
            value={'csrf_token':'local-test','user':{'must_change_password':False}}
            if path=='/api/auth/login' and mode=='mfa':value={'mfa_required':True,'challenge_token':'test'}
            elif path=='/api/auth/login' and mode=='change':value={'csrf_token':'test','must_change_password':True}
            elif path=='/api/auth/login' and mode=='recommend':value={'csrf_token':'test','mfa_enrollment_recommended':True}
            request.fulfill(json=value)
        elif path=='/login':request.fulfill(body=main.login_page().body,content_type='text/html; charset=utf-8')
        elif path in ('/static/login.js', '/static/update-session.js'):
            request.fulfill(body=Path('app'+path).read_text(),content_type='application/javascript')
        else:request.fulfill(body='<p id="landed">Console</p>',content_type='text/html')
    page.route('**/*',route)
    page.goto('https://raijin.test/login'+query)
    page.wait_for_function('window.raijinLocale !== undefined',timeout=4000)
    return page,calls


def login(browser,query,mode='password'):
    page,calls=open_page(browser,query,mode)
    page.locator('input[name=username]').fill('viewer')
    page.locator('input[name=password]').fill('Dummy-Password12345!')
    page.locator('button[type=submit]').click()
    if mode=='mfa':
        page.locator('input[name=code]').fill('123456');page.locator('button[type=submit]').click()
    elif mode=='change':
        page.locator('input[name=confirmation]').wait_for()
        page.locator('input[name=password]').fill('Updated-Dummy123456!')
        page.locator('input[name=confirmation]').fill('Updated-Dummy123456!')
        page.locator('button[type=submit]').click()
    elif mode=='recommend':page.locator('#mfa-skip').click()
    page.locator('#landed').wait_for()
    return page,calls


def switch(page, lang):
    page.locator('#login-language').select_option(lang)
    page.wait_for_function('lang => document.documentElement.lang === lang',
                           arg='en-US' if lang == 'en' else 'pt-BR',timeout=3000)
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')


def test_active_update_on_login_uses_embedded_catalog_without_a_session(browser):
    page,calls = open_page(browser,locale='pt-BR')
    page.set_default_timeout(4000)
    switch(page,'en')
    request_id = 'a'*32
    page.evaluate("""id => sessionStorage.setItem('raijin-update-session',JSON.stringify({
        request_id:id, revision:'b'.repeat(40), phase:'WAITING'}))""",request_id)
    page.route('**/api/update-readiness*', lambda r:r.fulfill(json={
        'state':'VALIDATING','request_id':request_id,'expected_revision':'b'*40,
        'detail_times':{'VALIDATE_FETCH':{'outcome':'SUCCEEDED'}}}))
    calls.clear()
    page.reload()
    modal = page.locator('#raijin-update-session')
    modal.get_by_text('Update validation',exact=True).wait_for()
    assert 'Fetch revision' in modal.inner_text()
    assert modal.locator('progress').get_attribute('aria-label') == 'Update progress'
    assert 'Diagnostics / send logs via PAR' in modal.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Diagnóstico / enviar logs pela PAR' in modal.inner_text()
    assert not any(path.startswith('/api/auth/') for path,_ in calls)
    page.close()


def test_login_language_changes_preserve_fields_errors_and_visibility(browser):
    page,calls = open_page(browser, locale='pt-BR')
    page.set_default_timeout(4000)
    assert page.title() == 'Login na console Raijin'
    page.locator('[type=submit]').click()
    assert 'obrigatórios' in page.inner_text('#message')
    page.fill('[name=username]', 'viewer')
    page.fill('[name=password]', 'fake-password')
    toggle = page.locator('.password-visibility-toggle')
    toggle.focus()
    assert 'Exibir senha' in page.inner_text('[role=tooltip]')
    page.evaluate("setLanguage('en')")
    assert 'Show password' in page.inner_text('[role=tooltip]')
    toggle.click()
    assert toggle.get_attribute('aria-label') == 'Hide password'
    assert page.inner_text('#message') == 'Complete all required fields.'
    switch(page, 'pt')
    assert page.input_value('[name=password]') == 'fake-password'
    assert toggle.get_attribute('aria-label') == 'Ocultar senha'
    assert not toggle.get_attribute('title')
    assert not any(method == 'POST' for _,method in calls)
    page.route('**/api/auth/login',lambda r:r.fulfill(status=401,json={'detail':'Invalid username or password'}))
    page.click('[type=submit]')
    page.get_by_text('Usuário ou senha inválidos.').wait_for()
    switch(page,'en')
    assert page.inner_text('#message') == 'Invalid username or password.'
    assert page.input_value('[name=username]') == 'viewer'
    page.reload()
    assert page.title() == 'Raijin Console sign-in'
    page.close()


@pytest.mark.parametrize('mode',['mfa','change','recommend'])
def test_login_challenge_and_enrollment_localize_in_place(browser,mode):
    page,calls = open_page(browser,mode=mode)
    page.set_default_timeout(4000)
    page.fill('[name=username]', 'viewer')
    page.fill('[name=password]', 'fake-password')
    page.click('[type=submit]')
    if mode == 'change':
        page.fill('[name=confirmation]','different-password')
        page.fill('[name=password]','a-valid-new-password')
        assert 'Set a new password' in page.inner_text('#login-instructions')
        page.click('[type=submit]')
        switch(page,'pt')
        assert page.inner_text('#message') == 'As senhas não coincidem.'
        assert page.input_value('[name=confirmation]') == 'different-password'
        page.fill('[name=confirmation]','a-valid-new-password')
        page.route('**/api/auth/password', lambda r:r.fulfill(status=422,json={
            'detail':'New password must differ from the current password and the last 3 password(s)'}))
        page.click('[type=submit]')
        page.get_by_text('Escolha outra senha.',exact=False).wait_for()
        switch(page,'en')
        assert 'previous 3' in page.inner_text('#message')
    elif mode == 'mfa':
        page.fill('[name=code]', '123456')
        assert 'six-digit' in page.inner_text('#login-instructions')
        switch(page,'pt')
        assert page.input_value('[name=code]') == '123456'
        page.route('**/api/auth/mfa/verify', lambda r:r.fulfill(status=401,json={'detail':'Invalid authentication code'}))
        page.click('[type=submit]')
        page.get_by_text('Código de autenticação inválido.').wait_for()
        switch(page,'en')
        assert page.inner_text('#message') == 'Invalid authentication code.'
    else:
        page.locator('#mfa-skip').wait_for()
        switch(page,'pt')
        assert page.inner_text('#mfa-skip') == 'Pular por enquanto'
        page.route('**/api/auth/mfa/enrollment',lambda r:r.fulfill(json={
            'secret':'fake-key','qr_code_url':'/api/auth/mfa/enrollment/qr'}))
        page.route('**/api/auth/mfa/enrollment/confirm',lambda r:r.fulfill(json={'recovery_codes':['FAKE-01','FAKE-02']}))
        page.click('#mfa-enroll-now')
        page.fill('[name=code]', '123456')
        switch(page,'en')
        assert page.input_value('[name=mfa_secret]') == 'fake-key'
        assert 'set up' in page.get_attribute('.mfa-qr','alt')
        page.click('[type=submit]')
        page.locator('#mfa-complete').wait_for()
        switch(page,'pt')
        assert 'recuperação' in page.inner_text('#login-instructions')
        assert page.inner_text('.recovery-codes') == 'FAKE-01 FAKE-02'
    assert calls.count(('/api/auth/login','POST')) == 1
    page.close()


@pytest.mark.parametrize('kind',KINDS)
def test_six_export_intents_survive_login_without_creating_an_export(browser,kind):
    scope='0' if kind in ('tasks','events') else '9223372036854775807'
    query=f'?export={kind}&scope_id={scope}'
    page,calls=login(browser,query)
    assert page.url=='https://raijin.test/'+query
    assert all(path.startswith('/api/auth/') for path,_method in calls)
    page.close()


@pytest.mark.parametrize('mode',['mfa','change','recommend'])
def test_mfa_password_change_and_optional_recommendation_do_not_drop_the_intent(browser,mode):
    page,_calls=login(browser,'?export=events&scope_id=0',mode)
    assert page.url=='https://raijin.test/?export=events&scope_id=0'
    page.close()


@pytest.mark.parametrize('query',['?next=https://evil.test','?export=__proto__&scope_id=0',
    '?export=tasks&scope_id=1','?export=source-report&scope_id=0',
    '?export=events&scope_id=0&scope_id=0','?export=events&scope_id=0&next=//evil.test',
    '?export=wave-manifest&scope_id=9223372036854775808'])
def test_login_has_no_arbitrary_or_malformed_return_destination(browser,query):
    page,_calls=login(browser,query)
    assert page.url=='https://raijin.test/'
    page.close()
