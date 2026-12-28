import os
from pathlib import Path

import pytest
from test_aws_auth_blocker_browser import setup_console

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('language', ['pt', 'en'])
@pytest.mark.parametrize('stale', [False, True])
def test_save_confirms_regional_changes_and_posts_complete_profile(stale, language):
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('async function saveAwsConnectionRegion(')
    function = shell[start:shell.index('\n</script>', start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        setup_console(page, '''<form id="aws-connection-region-form" data-region-id="7">
          <input id="aws-profile-access" value="PRIVATE"><input id="aws-profile-region" value="us-east-1">
          <input id="aws-profile-control-bucket" value="new-control"><input id="aws-profile-s3" value="https://new.example">
          <input id="aws-profile-sts" value=""><input id="aws-profile-s3control" value="">
          <input id="aws-profile-addressing" value="auto"><input id="aws-profile-ca" value="">
          <input id="aws-profile-active" type="checkbox" checked><button type="submit" id="go">Salvar</button></form>''')
        page.add_script_tag(content=Path('app/static/regional-maintenance.js').read_text())
        page.evaluate('setLanguage', language)
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.awsConnectionProfileId=2;
          window.awsConnectionProfileOpenSequence=1;window.awsConnectionRegionEditSequence=1;window.awsConnectionProfileController=new AbortController();
          window.calls=[];window.confirmations=[];window.messages=[];
          window.ask=async text=>{confirmations.push(text);return true};window.say=message=>{
            window.readMessage=()=>typeof message==='function'?message():message;
            messages.push(readMessage());
          };
          window.renderAwsConnectionRegions=async()=>{};window.loadAwsConnections=async()=>{};
          window.RaijinRegionalMaintenance.run=async action=>{await action();return true};
          window.api=async(path,options={})=>{calls.push({path,options});return options.method==='POST'
            ?{source_count:1}:{region:'us-east-1',current_profile:{aws_region:'us-east-1',access_mode:'PUBLIC',control_bucket:'old-control',
              s3_endpoint_url:'https://old.example',s3control_endpoint_url:null,sts_endpoint_url:null,
              s3_addressing_style:'auto',tls_ca_bundle_path:null,active:true},preview_token:(window.stale&&calls.length>1?'b':'a').repeat(64),
              divergent_source_ids:[],sources:[{id:18,name:'fonte',project_id:2}]}}}''')
        page.evaluate('value=>window.stale=value',stale)
        page.add_script_tag(content=function)
        page.evaluate("saveAwsConnectionRegion({preventDefault(){},currentTarget:document.querySelector('#aws-connection-region-form')})")
        confirmation=page.evaluate('confirmations[0]')
        assert '#18 fonte' in confirmation
        assert ('Access mode: Public → Private' if language=='en' else 'Modo de acesso: Público → Privado') in confirmation
        assert ('Affected sources:' if language=='en' else 'Sources afetadas:') in confirmation
        assert ('Control bucket' if language=='en' else 'Bucket de controle') + ': old-control → new-control' in confirmation
        calls=page.evaluate('calls')
        if stale:
            assert len(calls)==2 and all(call['options'].get('method','GET')=='GET' for call in calls)
            assert ('changed while waiting' if language=='en' else 'mudaram durante a espera') in page.evaluate('messages[0]')
        else:
            assert len(calls)==3 and calls[2]['options']['method']=='POST'
            assert 'https://new.example' in calls[2]['options']['body']
            assert 'new-control' in calls[2]['options']['body'] and 'profile-rollout' in calls[2]['path']
            assert ('maintenance' if language=='en' else 'manutenção') in page.evaluate('messages[0]')
        page.evaluate('setLanguage','pt' if language=='en' else 'en')
        expected=('mudaram durante a espera','changed while waiting') if stale else ('uma source','one source')
        assert expected[language=='pt'] in page.evaluate('readMessage()')
        assert len(calls)==page.evaluate('calls.length')
        assert page.evaluate('confirmations.length')==1
        browser.close()


@pytest.mark.parametrize('case', ['continue', 'cancel', 'hidden'])
def test_regional_preview_uses_shared_read_slots_and_respects_close(case):
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('async function saveAwsConnectionRegion(')
    function = shell[start:shell.index('\n</script>', start)]
    coordinator = Path('app/static/console-panel-reads.js').read_text()
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        setup_console(page, '''<form id="aws-connection-region-form" data-region-id="7">
          <input id="aws-profile-access" value="PRIVATE"><input id="aws-profile-region" value="us-east-1">
          <input id="aws-profile-control-bucket" value="new-control"><input id="aws-profile-s3" value="https://new.example">
          <input id="aws-profile-sts"><input id="aws-profile-s3control"><input id="aws-profile-addressing" value="auto">
          <input id="aws-profile-ca"><input id="aws-profile-active" type="checkbox" checked>
          <button type="submit">Salvar</button></form>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.awsConnectionProfileId=2;
          window.awsConnectionProfileOpenSequence=1;window.awsConnectionRegionEditSequence=1;
          window.awsConnectionProfileController=new AbortController();window.calls=[];window.holds=[];
          window.ask=async()=>false;window.say=()=>{};
          window.api=(path,options={})=>{
            calls.push({path,method:options.method||'GET'});
            if(path.startsWith('/hold'))return new Promise(resolve=>holds.push(resolve));
            return Promise.resolve({current_profile:{},preview_token:'a'.repeat(64),divergent_source_ids:[],
              sources:[{id:18,name:'fonte',project_id:2}]});
          };
        }''')
        page.add_script_tag(content=Path('app/static/regional-maintenance.js').read_text())
        page.add_script_tag(content=coordinator)
        page.add_script_tag(content=function)
        page.evaluate('''()=>{
          window.holdController=new AbortController();
          void RaijinPanelReads.fetchLong('/hold/1',{signal:holdController.signal});
          void RaijinPanelReads.fetchLong('/hold/2',{signal:holdController.signal});
        }''')
        page.wait_for_function('holds.length===2')
        if case=='hidden':
            page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:true})")
        page.evaluate("void saveAwsConnectionRegion({preventDefault(){},currentTarget:document.querySelector('#aws-connection-region-form')})")
        page.wait_for_function("document.querySelector('#aws-connection-region-form button').disabled")
        assert page.evaluate('calls.length')==2
        if case=='cancel':
            page.evaluate('awsConnectionProfileController.abort()')
        page.evaluate('holds[0]({})')
        if case=='cancel':
            page.wait_for_function("!document.querySelector('#aws-connection-region-form button').disabled")
            assert page.evaluate('calls.length')==2
        else:
            if case=='hidden':
                page.wait_for_timeout(100)
                assert page.evaluate('calls.length')==2
                page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:false});document.dispatchEvent(new Event('visibilitychange'))")
            page.wait_for_function('calls.length===3')
            page.wait_for_function("!document.querySelector('#aws-connection-region-form button').disabled")
            assert page.evaluate("calls[2].path.endsWith('/s3-endpoint-rollout')")
            assert page.evaluate("calls.every(call=>call.method==='GET')")
        page.evaluate('holds[1]({})')
        browser.close()
