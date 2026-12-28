"""Exercise the actual permission-row handler in Chromium without cloud calls."""
import os
from pathlib import Path

import pytest
from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_real_put_requests_consent_and_no_batch():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-permission-retry]')")
    handler = shell[start:shell.index('    });', start) + len('    });')]
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=True)
        page = browser.new_page()
        install_freshness(page)
        page.set_content('''<table><tr><td>Permissão</td><td>Evidência</td><td>
            <button data-permission-retry data-retry-scope="CONNECTION" data-probe-source-id="2"
                    data-permission="s3:PutObject">Testar</button></td><td>—</td></tr></table>''')
        page.add_script_tag(content='''window.calls=[];window.approved=false;window.question='';window.EventSource=undefined;
          window.ask=async text=>{question=text;return approved};window.selected=()=>7;window.say=()=>{};
          window.raijinLocale=()=> 'pt-BR';
          window.api=async(path,options)=>{calls.push({path,body:options?.body?JSON.parse(options.body):null});
            return options?.body?{id:'job1'}:{state:'COMPLETED',updated_at:'2026-12-16T00:00:00Z',
              result:{checks:[{permission:'s3:PutObject',status:'PASSED',evidence:{message:'Objeto criado'}}]}}};''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/permission-watch.js').read_text())
        helpers=shell[shell.index('    function permissionProbeReason(reason)'):shell.index('    function openAwsPermissionReport(report)')]
        start=shell.index('async function confirmLocalizedAction(')
        page.add_script_tag(content=shell[start:shell.index('function openAwsSecretTemplateModal(',start)])
        page.add_script_tag(content=helpers)
        page.add_script_tag(content=handler)
        page.get_by_role('button', name='Testar').click()
        assert page.evaluate('calls.length') == 0
        assert 'mantido no bucket de controle' in page.evaluate('question')
        page.evaluate('approved=true')
        page.get_by_role('button', name='Testar').click()
        page.wait_for_function("calls.length >= 2 && !document.querySelector('button').disabled")
        assert page.evaluate('calls[0].body.confirmed') is True
        assert page.evaluate('calls[0].body.permission') == 's3:PutObject'
        assert page.evaluate("calls.every(item=>!item.path.includes('batch')&&!item.path.includes('restore-permission-test'))")
        browser.close()
