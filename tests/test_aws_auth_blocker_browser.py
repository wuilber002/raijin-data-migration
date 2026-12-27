"""Opt-in real Chromium: auth recovery consent, JSON, layout and stale reads."""
import json
import os
from pathlib import Path

import pytest
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def setup_console(page, html='<html><body></body></html>'):
    static = Path('app/static')
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body=html))
    page.goto('http://raijin.test/')
    page.add_script_tag(content=(static / 'vendor/i18next-26.0.0.min.js').read_text())
    page.evaluate("""catalogs=>{
      window.i18nextHttpBackend={type:'backend',init(){},read(lang,ns,done){done(null,catalogs[lang])}};
    }""", {lang: json.loads((static / f'locales/{lang}.json').read_text()) for lang in ('en-US','pt-BR')})
    page.add_script_tag(content=(static / 'i18n.js').read_text())
    page.evaluate("setLanguage('pt')")


def test_auth_preview_waits_and_ignores_response_after_close():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        setup_console(page)
        page.evaluate('''()=>{window.fmt=String;window.escape=String;window.say=()=>{};window.calls=0;window.retry=null;
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');Math.random=()=>0;
          const set=window.setTimeout;window.setTimeout=(fn,ms,...args)=>ms===5000?(retry=fn,set(()=>{},ms)):set(fn,ms,...args);
          window.api=(path,options)=>{calls++;window.readOptions=options;return calls===1
            ?Promise.resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})
            :new Promise(resolve=>window.finish=resolve)};}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/aws-auth-blocks.js').read_text())
        page.evaluate('()=>{void openAwsAuthBlocks(3)}')
        page.wait_for_function('typeof retry === "function"')
        assert page.evaluate('readOptions.managedRead') is True
        page.evaluate('retry()')
        page.wait_for_function('typeof finish === "function"')
        page.get_by_role('button',name='Fechar').click()
        assert page.evaluate('readOptions.signal.aborted') is True
        page.evaluate('finish({items:[],more:false})')
        assert 'Nenhum contexto' not in page.locator('#aws-auth-blocks-message').inner_text()
        browser.close()


def test_auth_preview_preserves_previous_data_but_disables_stale_unlock():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        setup_console(page)
        page.evaluate('''()=>{window.fmt=String;window.escape=String;window.say=()=>{};window.calls=[];
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=(path,options={})=>{calls.push({path,options});if(calls.length===1)return Promise.resolve({items:[{
            context_key:'a'.repeat(64),incident_id:'b'.repeat(32),source_id:38,aws_region:'us-east-1',error_code:'InvalidClientTokenId',
            failure_count:2,operation:'AssumeRole',last_failure_at:'2026-12-04',source_count:1,sources:[{id:38,name:'source'}]}],more:false});
            return new Promise(resolve=>window.finish=resolve)};}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/aws-auth-blocks.js').read_text())
        page.evaluate('openAwsAuthBlocks(3)')
        consent=page.get_by_label('Corrigi a causa',exact=False);consent.check()
        button=page.get_by_role('button',name='Validar credenciais e desbloquear')
        assert button.is_enabled()
        page.evaluate('()=>{void openAwsAuthBlocks(3)}')
        page.wait_for_function('typeof finish === "function"')
        assert 'source' in page.locator('#aws-auth-blocks-content').inner_text()
        assert consent.is_disabled() and button.is_disabled()
        page.get_by_role('button',name='Fechar').click()
        page.evaluate('finish({items:[],more:false})')
        assert page.evaluate("calls.every(call=>(call.options.method||'GET')==='GET')")
        browser.close()


def test_identity_check_available_without_incident_and_never_unlocks():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        setup_console(page)
        page.evaluate('''() => {
          window.calls=[];window.fmt=String;window.escape=String;window.say=()=>{};
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path,options={})=>{
            window.calls.push({path,method:options.method||'GET'});
            return options.method==='POST' ? {status:'VALID',regions:[{region:'us-east-1',status:'VALID'}]} : {items:[],more:false};
          };
        }''')
        page.add_script_tag(content=Path('app/static/aws-auth-blocks.js').read_text())
        page.evaluate('window.openAwsAuthBlocks(3)')
        page.get_by_text('Nenhum contexto de autenticação bloqueado nesta conexão.').wait_for()
        page.get_by_role('button',name='Testar autenticação').click()
        page.get_by_text('us-east-1: identidade confirmada').wait_for()
        page.evaluate("setLanguage('en')")
        page.get_by_text('us-east-1: identity confirmed').wait_for()
        page.get_by_text('No authentication contexts are blocked for this connection.').wait_for()
        assert page.evaluate("window.calls.filter(x=>x.method==='POST')") == [
            {'path':'/api/aws-connections/3/test-identity','method':'POST'}]
        page.evaluate('''() => { window.api=async()=>({status:'FAILED',regions:[{
          region:'us-east-1',status:'FAILED',reason:'AccessDenied',
          aws_message:'AWS recusou <img src=x onerror=alert(1)>',aws_message_truncated:true,aws_request_id:'request-123'},
          {region:'us-east-2',status:'ACCOUNT_MISMATCH'},{region:'us-west-2',status:'NOT_TESTED'}]}); }''')
        page.get_by_role('button',name='Test authentication').click()
        result = page.locator('[data-auth-identity-result]')
        page.get_by_text('us-east-1: failed (AccessDenied)', exact=False).wait_for()
        assert 'AWS message: AWS recusou' in result.inner_text()
        assert '[truncated]' in result.inner_text() and 'AWS request ID: request-123' in result.inner_text()
        assert 'account mismatch' in result.inner_text() and 'not tested (time limit reached)' in result.inner_text()
        page.evaluate("setLanguage('pt')")
        assert 'Mensagem AWS: AWS recusou' in result.inner_text() and '[truncada]' in result.inner_text()
        page.get_by_text('AWS recusou <img src=x onerror=alert(1)>', exact=False).wait_for()
        assert page.locator('[data-auth-identity-result] img').count() == 0
        assert 'request-123' in page.locator('[data-auth-identity-result]').inner_text()
        page.evaluate("""() => { window.api=async()=>({
            status:'FAILED',reason:'SECRET_ACCOUNT_MISMATCH',regions:[]}); }""")
        page.get_by_role('button',name='Testar autenticação').click()
        page.get_by_text('O Secret OCI não corresponde à conta AWS esperada.', exact=False).wait_for()
        page.evaluate("setLanguage('en')")
        assert 'The OCI secret does not match the expected AWS account.' in result.inner_text()
        browser.close()


def test_auth_block_modal_requires_consent_uses_json_and_refresh_after_failure(tmp_path):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    styles=production_styles(shell)
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(viewport=dict(width=1200,height=900),timezone_id='UTC')
        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
        setup_console(page, f'<html><head><style>{styles}</style></head><body><div id="aws-connections"></div></body></html>')
        page.evaluate('''() => {
          window.calls=[]; window.fmt=n=>n.toLocaleString(raijinLocale()); window.notifications=[];
          window.$=selector=>document.querySelector(selector);window.awsConnections=[];
          window.renderAwsConnectionOptions=()=>{};window.renderAwsSecrets=()=>{};
          window.consoleRoleDenied=()=>false;
          window.escape=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
          window.say=value=>window.notifications.push(value);
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path,options={})=>{
            window.calls.push({path,options});
            if(path==='/api/aws-connections')return [{id:1,label:'Multiomics',aws_account_id:'123456789012',
              auth_blocked_contexts:window.unlocked?0:1,regions:[],sources:1}];
            if(options.method==='POST'){
              if(window.failPost)throw new Error('Validação falhou; bloqueio mantido: AccessDenied');
              window.unlocked=true;return {state:'CLEARED'};
            }
            return {items:window.unlocked?[]:[{
              context_key:'a'.repeat(64),incident_id:'b'.repeat(32),source_id:38,
              aws_region:'us-east-1',error_code:'InvalidClientTokenId',failure_count:2345,
              operation:'AssumeRole',last_failure_at:'2026-12-04T20:14:00Z',source_count:1,
              sources:[{id:38,name:'aamo <img src=x onerror=alert(1)>'}]}],more:false};
          };
        }''')
        loader=shell[shell.index('async function loadAwsConnections('):shell.index('async function viewAwsConnectionConfiguration')]
        page.add_script_tag(content=loader)
        page.add_script_tag(content=Path('app/static/aws-auth-blocks.js').read_text())
        page.evaluate('window.loadAwsConnections()')
        page.get_by_role('button',name='Bloqueios de autenticação AWS',exact=True).click()
        submit=page.get_by_role('button',name='Validar credenciais e desbloquear',exact=True)
        assert submit.is_disabled()
        assert page.locator('#aws-auth-blocks-content img').count()==0
        assert not page.evaluate("window.calls.some(call=>call.options.method==='POST')")
        consent=page.get_by_label('Corrigi a causa',exact=False)
        consent.check();assert submit.is_enabled()
        before = page.evaluate('calls.length')
        page.evaluate("setLanguage('en')")
        assert page.get_by_role('button',name='AWS authentication blocks',exact=True).count() == 1
        assert 'Authentication blocked (1)' in page.locator('#aws-connections').inner_text()
        assert page.get_by_label('I fixed the cause',exact=False).is_checked()
        assert page.get_by_role('button',name='Validate credentials and unblock').is_enabled()
        assert 'Affected sources: #38 aamo <img' in page.locator('#aws-auth-blocks-content').inner_text()
        incident = page.locator('#aws-auth-blocks-content .hint')
        assert 'Failures in this incident: 2,345' in incident.inner_text()
        assert '12/4/2026' in incident.inner_text()
        page.evaluate("setLanguage('pt')")
        assert 'Falhas observadas neste incidente: 2.345' in incident.inner_text()
        assert '04/12/2026' in incident.inner_text()
        assert consent.is_checked() and submit.is_enabled() and page.evaluate('calls.length') == before
        for width in [1200,390]:
            page.set_viewport_size(dict(width=width,height=900))
            layout=consent.evaluate('''input=>{
              const label=input.closest('label'),a=input.getBoundingClientRect(),b=label.getBoundingClientRect(),
                c=label.querySelector('span').getBoundingClientRect();
              return {inputLeft:a.left,labelLeft:b.left,inputRight:a.right,textLeft:c.left,
                right:b.right,textRight:c.right,direction:getComputedStyle(label).flexDirection};
            }''')
            assert layout['direction']=='row' and abs(layout['inputLeft']-layout['labelLeft'])<=1
            assert layout['textLeft']>=layout['inputRight']+5 and layout['textRight']<=layout['right']+1
            page.screenshot(path=str(tmp_path/f'aws-auth-blocks-{width}.png'))
        page.evaluate('window.failPost=true');submit.click()
        page.get_by_text('Não foi possível confirmar o desbloqueio:',exact=False).wait_for()
        page.evaluate("setLanguage('en')")
        assert 'The block remains in place: AccessDenied' in page.locator('#aws-auth-blocks-message').inner_text()
        page.evaluate("setLanguage('pt')")
        assert submit.is_disabled() and consent.is_disabled()
        page.get_by_role('button',name='Atualizar prévia',exact=True).click()
        consent.check();page.evaluate('window.failPost=false');submit.click()
        page.get_by_text('Nenhum contexto de autenticação bloqueado nesta conexão.',exact=True).wait_for()
        posts=page.evaluate("window.calls.filter(call=>call.options.method==='POST')")
        assert len(posts)==2
        assert all(post['options']['headers']['Content-Type']=='application/json' for post in posts)
        assert json.loads(posts[-1]['options']['body'])==dict(confirmed=True,source_id=38,incident_id='b'*32)
        assert '/api/aws-connections/1/auth-blocks/' in posts[-1]['path']
        assert not errors,errors
        print('browser_screenshots='+str(tmp_path))
        browser.close()
