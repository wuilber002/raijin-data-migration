import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('stale', [False, True])
def test_save_confirms_regional_changes_and_posts_complete_profile(stale):
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('async function saveAwsConnectionRegion(')
    function = shell[start:shell.index('\n</script>', start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('''<form id="aws-connection-region-form" data-region-id="7">
          <input id="aws-profile-access" value="PRIVATE"><input id="aws-profile-region" value="us-east-1">
          <input id="aws-profile-control-bucket" value="new-control"><input id="aws-profile-s3" value="https://new.example">
          <input id="aws-profile-sts" value=""><input id="aws-profile-s3control" value="">
          <input id="aws-profile-addressing" value="auto"><input id="aws-profile-ca" value="">
          <input id="aws-profile-active" type="checkbox" checked><button type="submit" id="go">Salvar</button></form>''')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.awsConnectionProfileId=2;
          window.awsConnectionProfileOpenSequence=1;window.awsConnectionRegionEditSequence=1;window.awsConnectionProfileController=new AbortController();
          window.calls=[];window.confirmations=[];window.messages=[];
          window.ask=async text=>{confirmations.push(text);return true};window.say=message=>messages.push(message);
          window.renderAwsConnectionRegions=async()=>{};window.loadAwsConnections=async()=>{};
          window.RaijinRegionalMaintenance={run:async action=>{await action();return true}};
          window.api=async(path,options={})=>{calls.push({path,options});return options.method==='POST'
            ?{source_count:1}:{region:'us-east-1',current_profile:{aws_region:'us-east-1',control_bucket:'old-control',
              s3_endpoint_url:'https://old.example',s3control_endpoint_url:null,sts_endpoint_url:null,
              s3_addressing_style:'auto',tls_ca_bundle_path:null,active:true},preview_token:(window.stale&&calls.length>1?'b':'a').repeat(64),
              divergent_source_ids:[],sources:[{id:18,name:'fonte',project_id:2}]}}}''')
        page.evaluate('value=>window.stale=value',stale)
        page.add_script_tag(content=function)
        page.evaluate("saveAwsConnectionRegion({preventDefault(){},currentTarget:document.querySelector('#aws-connection-region-form')})")
        assert '#18 fonte' in page.evaluate('confirmations[0]')
        calls=page.evaluate('calls')
        if stale:
            assert len(calls)==2 and all(call['options'].get('method','GET')=='GET' for call in calls)
            assert 'mudaram durante a espera' in page.evaluate('messages[0]')
        else:
            assert len(calls)==3 and calls[2]['options']['method']=='POST'
            assert 'https://new.example' in calls[2]['options']['body']
            assert 'new-control' in calls[2]['options']['body'] and 'profile-rollout' in calls[2]['path']
            assert 'manutenção' in page.evaluate('messages[0]')
        browser.close()
