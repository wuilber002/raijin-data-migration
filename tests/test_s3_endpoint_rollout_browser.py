import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_rollout_confirms_preview_and_posts_only_the_s3_endpoint():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('async function rolloutAwsS3Endpoint(')
    function = shell[start:shell.index('\n</script>', start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<form id="aws-connection-region-form" data-region-id="7"><input id="aws-profile-s3" value="https://new.example"><button type="button" id="go">Aplicar</button></form>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.awsConnectionProfileId=2;
          window.awsConnectionProfileOpenSequence=1;window.awsConnectionProfileController=new AbortController();
          window.calls=[];window.confirmations=[];window.messages=[];
          window.ask=async text=>{confirmations.push(text);return true};window.say=message=>messages.push(message);
          window.renderAwsConnectionRegions=async()=>{};window.loadAwsConnections=async()=>{};
          window.api=async(path,options={})=>{calls.push({path,options});return options.method==='POST'
            ?{source_count:1}:{region:'sa-east-1',current_endpoint:'https://old.example',preview_token:'a'.repeat(64),
              divergent_source_ids:[],sources:[{id:18,name:'fonte',project_id:2}]}}}''')
        page.add_script_tag(content=function)
        page.evaluate("rolloutAwsS3Endpoint(document.querySelector('#go'))")
        assert '#18 fonte' in page.evaluate('confirmations[0]')
        calls=page.evaluate('calls')
        assert len(calls)==2 and calls[1]['options']['method']=='POST'
        assert 'https://new.example' in calls[1]['options']['body']
        assert 'manutenção' in page.evaluate('messages[0]')
        browser.close()
