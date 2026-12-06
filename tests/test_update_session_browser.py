"""Real early-loaded guard; late host proof, expired auth, reload and outages."""
import os
from pathlib import Path

import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
REVISION='b'*40
REQUEST='a'*32


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    script=Path('app/static/update-session.js').read_text()
    stub='''
      window.calls=[];window.offline=false;window.authStatus=401;
      window.proof={request_id:'REQUEST',expected_revision:'REVISION',revision:'REVISION',state:'VERIFYING',ready:false,safe_to_login:false,progress:90};
      window.fetch=async(input,options={})=>{
        const path=new URL(input,location.href).pathname;calls.push({path,method:options.method||'GET'});
        if(path==='/api/slow')return new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>{window.aborted=true;reject(new DOMException('aborted','AbortError'))}));
        if(path==='/api/update-readiness'){
          if(offline)throw new TypeError('Failed to fetch');
          return new Response(JSON.stringify(proof),{status:200});
        }
        if(path==='/api/auth/me')return new Response('{}',{status:authStatus});
        return new Response('{}',{status:200});
      };
      window.EventSource=class {static OPEN=1;static CLOSED=2;static CONNECTING=0;constructor(url){this.url=url;this.readyState=1;calls.push({sse:url})}close(){this.closed=true;this.readyState=2}addEventListener(){}};
    '''.replace('REVISION',REVISION).replace('REQUEST',REQUEST)
    with playwright.sync_playwright() as tool:
        browser=tool.chromium.launch(headless=True,args=['--no-sandbox'])
        current=browser.new_page(viewport={'width':1280,'height':900})
        def route(request):
            path=request.request.url.split('?',1)[0]
            if path.endswith('/static/update-session.js'):
                request.fulfill(body=script,content_type='text/javascript; charset=utf-8')
            elif path.endswith('/login'):
                request.fulfill(body='<h1>Entrar</h1>',content_type='text/html; charset=utf-8')
            else:
                request.fulfill(body='<html><head><meta charset="utf-8"><script>'+stub+'</script><script src="/static/update-session.js"></script></head><body><main id="panel"><button id="action">Operar</button></main></body></html>',content_type='text/html; charset=utf-8')
        current.route('http://console.test/**',route)
        current.goto('http://console.test/')
        current.clock.install()
        yield current
        browser.close()


def begin(page):
    page.evaluate('''value=>raijinUpdateSession.begin(value)''',{'request_id':REQUEST,'revision':REVISION})
    page.locator('#raijin-update-session').wait_for()


def tick(page):
    before=page.evaluate("calls.filter(call=>call.path==='/api/update-readiness').length")
    page.clock.fast_forward(3100)
    page.wait_for_function("before=>location.pathname==='/login'||(window.calls||[]).filter(call=>call.path==='/api/update-readiness').length>before",arg=before)


def test_target_api_liveness_alone_never_unblocks_and_escape_cannot_close(page):
    begin(page)
    page.keyboard.press('Escape')
    for _ in range(3):tick(page)
    assert page.locator('#raijin-update-session').is_visible()
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.url=='http://console.test/'
    assert not page.evaluate("calls.some(call=>call.path==='/healthz')")


def test_normal_queries_and_sse_stop_while_correlated_controls_remain_available(page):
    page.evaluate("window.slow=fetch('/api/slow').catch(()=>{});window.stream=new EventSource('/api/stream/operations')")
    begin(page)
    page.wait_for_function('window.aborted===true')
    assert page.evaluate('stream.closed')
    before=page.evaluate('calls.length')
    page.evaluate("async()=>{for(const path of ['/api/operations','/api/tasks','/api/console-presence/heartbeat'])await fetch(path).catch(()=>{});new EventSource('/api/stream/operations')}")
    assert page.evaluate('calls.length')==before
    page.evaluate("fetch('/api/admin/updates/cancel',{method:'POST'})")
    assert page.evaluate("calls.some(call=>call.path==='/api/admin/updates/cancel')")


def test_outage_wrong_request_wrong_revision_and_unready_auth_preserve_the_lock(page):
    begin(page)
    page.evaluate('offline=true');tick(page)
    assert 'Reconectando' in page.locator('#raijin-update-session').inner_text()
    page.evaluate("offline=false;proof={...proof,request_id:'c'.repeat(32),state:'SUCCEEDED',ready:true,safe_to_login:true}")
    tick(page)
    page.evaluate("proof.request_id='a'.repeat(32);proof.expected_revision='d'.repeat(40)")
    tick(page)
    page.evaluate("proof.expected_revision='b'.repeat(40);authStatus=503")
    tick(page);tick(page)
    assert page.url=='http://console.test/' and page.locator('#raijin-update-session').is_visible()


def test_only_two_correlated_full_proofs_then_auth_readiness_trigger_logout_and_login(page):
    begin(page)
    page.evaluate("proof={...proof,state:'SUCCEEDED',progress:100,ready:true,safe_to_login:true}")
    tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('progress').get_attribute('value')=='99'
    tick(page)
    page.wait_for_url('http://console.test/login')
    record=page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))")
    assert record['phase']=='LOGIN_READY' and record['request_id']==REQUEST


def test_reload_during_install_restores_overlay_before_normal_panel_requests(page):
    begin(page)
    page.reload()
    page.locator('#raijin-update-session').wait_for()
    assert page.evaluate('raijinUpdateSession.active()')
    page.evaluate("fetch('/api/operations').catch(()=>{})")
    assert not page.evaluate("calls.some(call=>call.path==='/api/operations')")
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_failed_update_never_redirects_as_success_even_when_old_platform_is_ready(page):
    begin(page)
    page.evaluate("proof={...proof,state:'ROLLED_BACK',ready:false,safe_to_login:true}")
    tick(page);tick(page)
    assert page.url=='http://console.test/'
    page.get_by_role('button',name='Entrar para revisar a manutenção',exact=True).click()
    page.wait_for_url('http://console.test/login')


def test_rejected_unsubmitted_request_can_release_local_overlay_without_host_mutation(page):
    begin(page)
    page.evaluate('raijinUpdateSession.rejectUnsent()')
    assert page.locator('#raijin-update-session').count()==0
    assert not page.locator('#panel').evaluate('node=>node.inert')
    assert page.evaluate("sessionStorage.getItem('raijin-update-session')") is None
    assert not page.evaluate("calls.some(call=>call.method==='POST')")
