"""Use the actual configuration modal, panel reader and authenticated API wrapper."""
import os

import pytest
from test_wave_configuration_removal_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def configure(page, role='OPERATOR', enabled=True):
    page.evaluate("""async ([role,enabled])=>{
      window.raijinConsoleRole=role; window.writes=[];window.reads=[];
      window.entry={id:22,mode:'incremental',revision:2,status:'WAITING_FOR_FILES',wave_count:0,
        parameters:{prefix_uri:'s3://example/approved/'},incremental:null};
      window.fetch=async(path,options={})=>{
        if(options.method==='POST'){
          writes.push({path,body:JSON.parse(options.body),csrf:options.headers.get('x-raijin-csrf-token')});
          if(writes.length===1)throw new TypeError('unavailable');
          entry.status=writes.length===2?'PREVIEW':'LISTED';
          entry.incremental={job_id:45,historical_objects:3,historical_bytes:100,observed_objects:5,
            observed_bytes:150,admitted_objects:0,admitted_bytes:0,excluded_count:0};
          return new Response(JSON.stringify({job_id:45}));
        }
        reads.push(path);
        return new Response(JSON.stringify({items:[entry],incremental_enabled:enabled}));
      };
      await loadWaveConfigurations();
    }""", [role, enabled])


def test_empty_listing_does_not_hide_previous_work(page):
    configure(page)
    page.evaluate("""async ()=>{
      entry.status='IN_PROGRESS';
      entry.incremental={job_id:46,state:'EMPTY',observed_objects:0,observed_bytes:0,
        admitted_objects:0,admitted_bytes:0,excluded_count:0,open_runs:1,blocked_runs:0};
      await loadWaveConfigurations();
    }""")
    text = page.locator('#wave-configurations-list').inner_text()
    assert 'Em processamento' in text and 'Resultado da listagem: Prefixo vazio' in text
    assert 'Execuções pendentes: 1' in text
    assert page.locator('[data-action="DISCOVER"]').is_enabled()


def test_incremental_modal_retries_and_uses_preview_identity(page):
    configure(page)
    button = page.locator('[data-incremental="22"][data-action="DISCOVER"]')
    button.click()
    page.wait_for_function('writes.length===1')
    button.click()
    page.locator('[data-action="NEW_ONLY"]').wait_for()
    assert '3 arquivos · 100 B' in page.locator('#wave-configurations-list').inner_text()
    page.locator('[data-action="NEW_ONLY"]').click()
    page.wait_for_function('writes.length===3')
    writes = page.evaluate('writes')
    assert writes[0] == writes[1] and writes[0]['body']['request_id']
    assert writes[2] == dict(path='/api/sources/34/wave-configurations/22/incremental-scope',
        body=dict(job_id=45, revision=2, choice='NEW_ONLY'), csrf='csrf-removal-test')
    assert not any('data-totals' in path for path in page.evaluate('reads'))


@pytest.mark.parametrize('role,enabled', [('VIEWER', True), ('ADMIN', False)])
def test_incremental_modal_read_only(page, role, enabled):
    configure(page, role, enabled)
    assert 's3://example/approved/' in page.locator('#wave-configurations-list').inner_text()
    assert not page.locator('[data-incremental]').count()
    assert page.evaluate('writes') == []
