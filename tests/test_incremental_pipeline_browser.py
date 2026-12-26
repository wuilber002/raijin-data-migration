"""Use the actual configuration modal, panel reader and authenticated API wrapper."""
import json
import os
from pathlib import Path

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


def test_more_configurations_carries_parent_cursor_once(page):
    configure(page)
    page.evaluate("""async ()=>{
      window.reads=[];
      window.fetch=async path=>{
        reads.push(path);
        const index=reads.length;
        return new Response(JSON.stringify({items:[{...entry,id:[22,70,69][index-1],
          mode:index===1?'incremental':'incremental-batch',data_totals:{objects:1,size_bytes:5}}],
          incremental_enabled:true,next_before_incremental:index===1,
          next_before_id:[22,70,null][index-1]}));
      };
      await loadWaveConfigurations();
    }""")
    more = page.locator('#wave-configurations-more')
    more.click()
    page.locator('[data-config-data="70"]').wait_for()
    more.click()
    page.locator('[data-config-data="69"]').wait_for()
    assert more.is_hidden()
    paths = page.evaluate('reads')
    assert len(paths) == 3 and all('incremental_first=true' in path for path in paths)
    assert 'before_id=22&before_incremental=true' in paths[1]
    assert 'before_id=70&before_incremental=false' in paths[2]
    assert page.locator('[data-action="DISCOVER"]').count() == 1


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


def test_language_switch_preserves_loaded_configuration_without_reads(page):
    configure(page)
    catalog=json.loads(Path('app/static/locales/en-US.json').read_text())
    page.evaluate(r"""catalog=>{
      window.uiText=key=>catalog[key]||key;
      window.t=(key,values={})=>uiText(key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""",catalog)
    assert page.get_by_role('button',name='Run incremental discovery').is_enabled()
    assert 'No listing yet.' in page.locator('#wave-configurations-list').inner_text()
    assert page.evaluate('[reads.length,writes.length]') == [1,0]


@pytest.mark.parametrize('state,flag,pt,en', [
    ('FAILED', 'destination_conflict', 'mesmo objeto no OCI', 'same OCI object'),
    ('FAILED', 'listing_conflict', 'O checkpoint anterior foi preservado', 'The previous checkpoint was kept'),
    ('LISTED', 'preparation_held', 'O Express aguarda a liberação da origem', 'Raijin will retry automatically'),
])
def test_incremental_warning_in_both_languages(page, state, flag, pt, en):
    configure(page)
    catalogs = {loc: json.loads(Path(f'app/static/locales/{loc}.json').read_text())
                for loc in ('pt-BR', 'en-US')}
    page.evaluate(r"""async ([catalogs,state,flag])=>{
      window.currentLocale='pt-BR';
      window.t=(key,values={})=>(catalogs[currentLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      entry.status=state;
      entry.incremental={job_id:45,state,[flag]:true,
        observed_objects:5,observed_bytes:150,admitted_objects:0,admitted_bytes:0,excluded_count:0};
      await loadWaveConfigurations();
    }""", [catalogs,state,flag])
    listing = page.locator('#wave-configurations-list')
    assert pt in listing.inner_text()
    page.evaluate("currentLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert en in listing.inner_text() and pt not in listing.inner_text()
    assert page.evaluate('[reads.length,writes.length]') == [2, 0]

def test_single_use_preview_explains_choices_and_never_offers_a_replay(page):
    configure(page)
    catalogs = {loc: json.loads(Path(f'app/static/locales/{loc}.json').read_text())
                for loc in ('pt-BR', 'en-US')}
    page.evaluate(r"""async catalogs=>{
      window.currentLocale='pt-BR';
      window.t=(key,values={})=>(catalogs[currentLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      entry.preparation_mode='SINGLE_USE';
      await loadWaveConfigurations();
    }""", catalogs)
    assert page.locator('[data-action="DISCOVER"]').is_enabled()
    page.evaluate("""async ()=>{
      entry.status='PREVIEW';
      entry.incremental={job_id:45,state:'PREVIEW',historical_objects:1,historical_bytes:150,
        observed_objects:1,observed_bytes:150,admitted_objects:0,admitted_bytes:0,excluded_count:0};
      await loadWaveConfigurations();
    }""")
    listing = page.locator('#wave-configurations-list')
    assert 'exclui o único arquivo' in listing.inner_text()
    assert page.locator('[data-action="NEW_ONLY"]').is_enabled()
    assert page.locator('[data-action="INCLUDE_LISTED"]').is_enabled()
    page.evaluate("currentLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'allows preparation, not transfer' in listing.inner_text()
    assert page.evaluate('[reads.length,writes.length]') == [3, 0]
    page.evaluate("entry.preparation_mode='OUT_OF_SCOPE';loadWaveConfigurations()")
    assert not page.locator('[data-incremental]').count()
    assert 'allows preparation' not in listing.inner_text()
    for state in ('NO_NEW_FILES', 'FAILED', 'REVIEW', 'IN_PROGRESS'):
        page.evaluate("""async state=>{
          entry.preparation_mode='SINGLE_USE';
          entry.incremental.state=entry.status=state;
          await loadWaveConfigurations();
        }""", state)
        assert 'requires a new approval' in listing.inner_text()
        assert not page.locator('[data-incremental]').count()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'exige nova autorização' in listing.inner_text()
    assert page.evaluate('writes') == []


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
