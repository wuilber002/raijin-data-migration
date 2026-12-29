"""Exercise the real confirmation and locale runtime with simulated discovery."""
import os
from pathlib import Path

import pytest
from test_console_locale_audit_browser import shell
from test_permission_probe_locale_browser import install_probe
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install(page):
    install_probe(page,'pt')
    html=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      window.permissionHistoryText=()=> 'Historical report';
      window.openAwsPermissionReport=report=>{
        $('#project-aws-permissions-content').innerHTML=report.connections.map((_,i)=>
          '<h3 data-permission-connection-index="'+i+'"></h3><section><p></p></section>').join('');
      };
      window.loadCurrentAwsPermissionReport=async()=>{throw Error('raw-provider')};
      window.loadTasks=window.loadEvents=window.loadDiscoveryQueue=async()=>{};
      window.draw= (changes={},historical=false)=>{
        const probe={available:true,objects_remaining:1234,request_cost:{requests_remaining:1234,
          full_scan_estimate_usd:0.123,regions:[{rate_source:'connection'},{rate_source:'aws_public'}]},...changes};
        const connection={connection_id:5,intelligent_tiering_archive_probe:probe};
        openAwsPermissionReport({project_id:7,historical,connections:[connection,connection]});
      };
    }""")
    start=html.index('    const openAwsPermissionReportWithIntelligentTieringProbe=')
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithLeds=',start)])
    page.evaluate('draw()')
    return page.locator('.permission-tiering-probe')


@pytest.mark.parametrize('outcome',['created','reused','error'])
def test_confirmation_and_result_follow_locale_once(shell,outcome):
    areas=install(shell)
    assert '1.234' in areas.first.inner_text()
    areas.first.locator('button').click()
    shell.evaluate("setLanguage('en')")
    dialog=shell.locator('#confirm-modal-message').inner_text()
    assert 'all regions' in dialog and 'charges' in dialog and '0.123000' in dialog
    shell.evaluate('finishConfirmation(true)')
    shell.wait_for_function('calls.length===1')
    shell.evaluate("setLanguage('pt')")
    assert areas.last.locator('button').is_disabled()
    assert 'Enfileirando' in areas.first.inner_text()
    shell.evaluate("""outcome=>outcome==='error'?calls[0].reject(Error('provider-123')):
        calls[0].resolve({job_id:123,state:'READY',reused:outcome==='reused'})""",outcome)
    shell.evaluate("setLanguage('en')")
    text=areas.first.inner_text()
    if outcome=='error':
        assert 'Could not start' in text and 'provider-123' in text
        assert areas.last.locator('button').is_enabled()
    else:
        assert ('already in progress' if outcome=='reused' else 'created in') in text
        assert 'raw-provider' in text and 'Track search #123' in text
        assert areas.last.locator('button').is_disabled()
    assert shell.evaluate('calls.length')==1


def test_readonly_cost_and_status(shell):
    areas=install(shell)
    shell.evaluate("draw({request_cost:{requests_remaining:1}},true)")
    shell.evaluate("setLanguage('en')")
    assert areas.first.locator('button').is_disabled()
    assert 'Cost unavailable' in areas.first.inner_text()
    shell.evaluate("draw({active:true,objects_examined:1234})")
    assert 'Objects checked: 1,234' in areas.first.inner_text()
    shell.evaluate("setLanguage('pt')")
    assert 'Objetos já observados: 1.234' in areas.first.inner_text()
    assert shell.evaluate('calls.length')==0
