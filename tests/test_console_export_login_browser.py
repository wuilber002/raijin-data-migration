"""Real login script preserves only six typed export destinations, no next URL."""
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')
KINDS=['source-report','source-inventory','project-inventory','wave-manifest','tasks','events']


def login(browser,query,mode='password'):
    page=browser.new_page()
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
        elif path=='/login':request.fulfill(body=Path('app/static/login.html').read_text(),content_type='text/html')
        else:request.fulfill(body='<p id="landed">Console</p>',content_type='text/html')
    page.route('**/*',route)
    page.goto('https://raijin.test/login'+query)
    page.add_script_tag(content=Path('app/static/login.js').read_text())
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
