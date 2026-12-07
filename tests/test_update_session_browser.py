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
        sessionStorage.setItem('observed-update-calls',JSON.stringify(calls));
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


@pytest.mark.parametrize('state',['FAILED','REJECTED','ROLLED_BACK'])
def test_interrupted_update_returns_to_login_automatically_only_after_safe_platform_proof(page,state):
    begin(page)
    page.evaluate('state=>{proof={...proof,state,ready:false,safe_to_login:false}}',state)
    tick(page);tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('[data-update-review]').count()==0
    page.evaluate('proof.safe_to_login=true')
    tick(page)
    assert page.url=='http://console.test/'
    tick(page)
    page.wait_for_url('http://console.test/login')
    assert not page.evaluate("JSON.parse(sessionStorage.getItem('observed-update-calls')).some(call=>call.path==='/api/admin/maintenance/resume')")


def test_rejected_unsubmitted_request_can_release_local_overlay_without_host_mutation(page):
    begin(page)
    page.evaluate('raijinUpdateSession.rejectUnsent()')
    assert page.locator('#raijin-update-session').count()==0
    assert not page.locator('#panel').evaluate('node=>node.inert')
    assert page.evaluate("sessionStorage.getItem('raijin-update-session')") is None
    assert not page.evaluate("calls.some(call=>call.method==='POST')")


@pytest.mark.parametrize('state',['VALIDATING','DRAINING','BACKING_UP','DEPLOYING','RESTARTING','VERIFYING'])
def test_in_progress_has_no_manual_probe_and_recovery_remains_hidden_with_console_button_css(page,state):
    # Real index.html uses an author display rule that overrides UA [hidden].
    page.add_style_tag(content='button{display:inline-flex}')
    page.evaluate('state=>{proof={...proof,state,progress:35}}',state)
    begin(page);tick(page)
    assert page.locator('[data-update-retry]').count()==0
    assert not page.get_by_role('button',name='Verificar novamente',exact=True).count()
    assert page.locator('[data-update-review]').count()==0
    assert page.locator('[data-update-cancel]').is_visible()==(state in ('VALIDATING','DRAINING','BACKING_UP'))
    assert page.evaluate("calls.filter(call=>call.path==='/api/update-readiness').length")>=2
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_cancel_remains_two_clicks_and_never_releases_the_screen_or_maintenance(page):
    page.evaluate("proof={...proof,state:'BACKING_UP',progress:35}")
    begin(page);tick(page)
    page.get_by_role('button',name='Cancelar atualização e manter manutenção',exact=True).click()
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/updates/cancel')")
    page.get_by_role('button',name='Confirmar cancelamento no próximo ponto seguro',exact=True).click()
    page.wait_for_function("calls.some(call=>call.path==='/api/admin/updates/cancel'&&call.method==='POST')")
    assert page.locator('#raijin-update-session').is_visible()
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.locator('[data-update-review]').count()==0
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/maintenance/resume')")


@pytest.mark.parametrize('state',['BACKING_UP','SUCCEEDED'])
def test_inconsistent_safe_to_login_never_skips_terminal_success_readiness(page,state):
    page.evaluate('state=>{proof={...proof,state,ready:false,safe_to_login:true}}',state)
    begin(page);tick(page);tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_two_safe_proofs_must_agree_on_terminal_outcome_and_installed_revision(page):
    begin(page)
    page.evaluate("proof={...proof,state:'REJECTED',ready:false,safe_to_login:true}")
    tick(page)
    page.evaluate("proof={...proof,state:'ROLLED_BACK',revision:'c'.repeat(40)}")
    tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('#panel').evaluate('node=>node.inert')
    tick(page)
    page.wait_for_url('http://console.test/login')
