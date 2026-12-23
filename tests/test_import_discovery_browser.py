"""Production modal + exact-key component, with only HTTP response fakes."""
import os
from pathlib import Path

import pytest
from test_wave_configuration_draft_browser import page

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def discovery_page(page):
    page.evaluate('''() => {
      const originalApi=api;
      window.draftFrom=path=>path.split('?')[0].split('/').pop();
      window.discoveryCalls=[];window.discoveryState='COMPLETED';
      window.previewResult={objects:1284,bytes:2649812775075,estimated_waves:3,missing:4,
        missing_examples:['allowed/missing'],storage_classes:[]};
      api=async function(path,options={}){
        if(!path.includes('/import-discovery/'))return originalApi(path,options);
        discoveryCalls.push({path,method:options.method||'GET',body:options.body});
        if(options.method==='POST'&&window.delayDiscovery)return new Promise(resolve=>window.finishDiscovery=resolve);
        if(options.method==='DELETE')return {cancelled:true};
        if(!options.method&&window.failDiscovery)throw new Error('connection interrupted');
        if(!options.method&&discoveryState==='COMPLETED')window.previewResult={objects:1288,bytes:2649812777963,
          estimated_waves:3,missing:0,storage_classes:[]};
        return {draft_id:draftFrom(path),state:discoveryState,total:4,completed:4,found:4,expires_at:new Date(Date.now()+1800000).toISOString(),
          items:[{draft_id:draftFrom(path),sequence:1,object_key:'allowed/<img src=x onerror=alert(1)>',state:'FOUND'}],next_after:null};
      };
      document.querySelector('#wave-creation-method').value='import-pipeline';showWaveCreationMethod();
    }''')
    page.add_script_tag(content=Path('app/static/import-discovery.js').read_text())
    page.locator('#import-pipeline-file').set_input_files({'name':'import.txt','mimeType':'text/plain',
        'buffer':b's3://test-bucket/allowed/missing\n'})
    page.evaluate('loadImportPipelineFile()')
    assert page.locator('[data-discover]').is_visible()
    return page


def test_no_implicit_cloud_and_finished_job_revalidates_without_creating_pipeline(discovery_page):
    page=discovery_page
    assert page.evaluate('discoveryCalls.length')==0
    page.locator('[data-discover]').click()
    page.wait_for_function("document.querySelector('#import-discovery-feedback').textContent.includes('4/4')")
    page.wait_for_function("document.querySelector('#import-pipeline-wave-preview').textContent.includes('1288')")
    assert page.evaluate("discoveryCalls.filter(item=>item.method==='POST').length")==1
    assert page.evaluate("discoveryCalls.filter(item=>item.method==='GET').length")==1
    assert page.evaluate('importPipelinePayload().discovery_draft_id')
    assert not page.evaluate('raijinImportDiscovery.pending()')
    assert page.locator('#import-discovery-feedback img').count()==0
    assert not page.evaluate("calls.some(item=>/waves\\/import-pipeline$/.test(item.path))")


def test_targeted_discovery_localizes_existing_results_without_new_requests(discovery_page):
    page=discovery_page
    page.locator('[data-discover]').click()
    page.wait_for_function('Boolean(importPipelinePayload().discovery_draft_id)')
    page.wait_for_function("$('#import-pipeline-wave-preview').textContent.includes('1288')")
    feedback=page.locator('#import-discovery-feedback')
    assert 'Consulta concluída' in feedback.inner_text()
    before=page.evaluate('[discoveryCalls.length,calls.length]')
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Targeted discovery: Check complete' in feedback.inner_text()
    assert 'allowed/<img src=x onerror=alert(1)>' in feedback.inner_text()
    assert 'object(s) found' in page.locator('#import-pipeline-wave-preview').inner_text()
    assert page.evaluate('[discoveryCalls.length,calls.length]') == before


@pytest.mark.parametrize('exit',['cancel','escape','backdrop','programmatic'])
def test_all_modal_exits_clear_form_preview_and_release_draft(discovery_page,exit):
    page=discovery_page;page.locator('[data-discover]').click()
    page.wait_for_function('Boolean(importPipelinePayload().discovery_draft_id)')
    if exit=='cancel':page.get_by_role('button',name='Cancelar',exact=True).click()
    elif exit=='escape':page.keyboard.press('Escape')
    elif exit=='backdrop':page.locator('#wave-configurations-modal').click(position={'x':3,'y':3})
    else:page.evaluate("closeModal('#wave-configurations-modal')")
    page.wait_for_function("discoveryCalls.some(item=>item.method==='DELETE')")
    assert page.locator('#import-discovery-feedback').inner_text()==''
    assert page.evaluate("importPipelineContent===''&&!importPipelinePayload().discovery_draft_id")
    assert page.locator('#import-pipeline-file').input_value()==''
    page.locator('#source-action-menu > summary').click()
    page.locator('#wave-configure-open').click()
    page.get_by_role('button',name='Nova configuração',exact=True).click()
    assert page.locator('#import-discovery-feedback').inner_text()==''
    assert '1288' not in page.locator('#import-pipeline-wave-preview').inner_text()


def test_cancel_while_post_pending_discards_late_response_and_repeats_release(discovery_page):
    page=discovery_page;page.evaluate('window.delayDiscovery=true')
    page.locator('[data-discover]').click()
    page.wait_for_function("typeof finishDiscovery==='function'")
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.evaluate('finishDiscovery({})')
    page.wait_for_function("discoveryCalls.filter(item=>item.method==='DELETE').length===2")
    assert page.locator('#import-discovery-feedback').inner_text()==''
    assert not page.evaluate('importPipelinePayload().discovery_draft_id')
    assert not page.evaluate("discoveryCalls.some(item=>item.method==='GET')")


def test_network_failure_keeps_uncertain_job_visible_and_cancel_still_works(discovery_page):
    page=discovery_page;page.evaluate('window.failDiscovery=true')
    page.locator('[data-discover]').click()
    page.wait_for_function("document.querySelector('#import-discovery-feedback').textContent.includes('pode continuar no servidor')")
    assert page.evaluate('raijinImportDiscovery.pending()')
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.wait_for_function("discoveryCalls.some(item=>item.method==='DELETE')")
    assert page.locator('#import-discovery-feedback').inner_text()==''


def test_file_replacement_releases_old_selection_and_removes_its_draft_token(discovery_page):
    page=discovery_page;page.locator('[data-discover]').click()
    page.wait_for_function('Boolean(importPipelinePayload().discovery_draft_id)')
    page.locator('#import-pipeline-file').set_input_files({'name':'other.txt','mimeType':'text/plain',
        'buffer':b's3://test-bucket/allowed/other\n'})
    page.wait_for_function("discoveryCalls.some(item=>item.method==='DELETE')")
    assert not page.evaluate('importPipelinePayload().discovery_draft_id')


def test_partial_retry_reuses_draft_without_cancelling_earlier_successes(discovery_page):
    page=discovery_page
    page.evaluate('''() => {
      const original=api;window.repaired=false;
      api=async function(path,options={}){
        if(path.includes('/import-discovery/')&&!options.method&&!repaired){
          discoveryCalls.push({path,method:'GET'});
          previewResult={objects:1287,bytes:12345,estimated_waves:3,missing:1,missing_examples:['allowed/missing'],storage_classes:[]};
          return {draft_id:draftFrom(path),state:'COMPLETED',total:4,completed:4,found:3,expires_at:new Date(Date.now()+1800000).toISOString(),
            items:[{draft_id:draftFrom(path),sequence:1,object_key:'allowed/missing',state:'NOT_FOUND'}],next_after:null};
        }
        if(path.endsWith('/retry'))repaired=true;
        return original(path,options);
      };
    }''')
    page.locator('[data-discover]').click()
    page.locator('[data-again]').wait_for()
    identity=page.evaluate('importPipelinePayload().discovery_draft_id')
    page.locator('[data-again]').click()
    page.wait_for_function('window.repaired&&document.querySelector("#import-pipeline-wave-preview").textContent.includes("1288")')
    assert page.evaluate('importPipelinePayload().discovery_draft_id')==identity
    assert not page.evaluate("discoveryCalls.some(item=>item.method==='DELETE')")
    assert page.evaluate("discoveryCalls.filter(item=>item.path.endsWith('/retry')).length")==1


def test_progress_spinner_is_really_animated(discovery_page):
    page=discovery_page;page.evaluate("window.discoveryState='RUNNING'")
    page.locator('[data-discover]').click()
    spinner=page.locator('#import-discovery-feedback .wave-configuration-save-spinner')
    spinner.wait_for()
    first=spinner.evaluate('node=>getComputedStyle(node).transform')
    page.wait_for_timeout(180)
    second=spinner.evaluate('node=>getComputedStyle(node).transform')
    assert first!=second
    assert spinner.evaluate("node=>node.getAnimations().some(animation=>animation.playState==='running')")


def test_discovery_poll_preserves_focused_pagination_and_scroll(discovery_page):
    page=discovery_page
    page.evaluate("""()=>{
      const base=api;
      window.reads=0;
      api=async(path,options={})=>{
        if(!path.includes('/import-discovery/')||options.method)return base(path,options);
        return {draft_id:draftFrom(path),state:'RUNNING',total:300,completed:++reads,found:1,
          expires_at:new Date(Date.now()+1800000).toISOString(),next_after:100,
          items:Array.from({length:100},(_,i)=>({draft_id:draftFrom(path),sequence:i+1,object_key:'key-'+i,state:'FOUND'}))};
      };
    }""")
    page.locator('[data-discover]').click()
    more=page.locator('[data-more]')
    more.focus()
    scroll=more.evaluate("el=>el.closest('.modal-panel').scrollTop")
    page.wait_for_function("document.querySelector('#import-discovery-feedback').textContent.includes('2/300')")
    assert more.evaluate("el=>document.activeElement===el")
    assert more.evaluate("el=>el.closest('.modal-panel').scrollTop")==scroll


def test_page_change_ignores_superseded_discovery_response(discovery_page):
    page=discovery_page
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{const original=api;window.pendingDiscovery=[];
      api=async(path,options={})=>{
        if(!path.includes('/import-discovery/')||options.method)return original(path,options);
        if(!pendingDiscovery.length){pendingDiscovery.push({initial:true});return {draft_id:draftFrom(path),state:'RUNNING',total:4,completed:1,
          found:1,expires_at:new Date(Date.now()+1800000).toISOString(),items:[{draft_id:draftFrom(path),sequence:1,object_key:'first',state:'FOUND'}],next_after:1}}
        return new Promise(resolve=>pendingDiscovery.push({path,resolve,signal:options.signal}));
      }}''')
    page.locator('[data-discover]').click()
    page.locator('[data-more]').wait_for()
    page.locator('[data-more]').click()
    page.wait_for_function('pendingDiscovery.length===2')
    page.locator('[data-more]').click()
    page.wait_for_function('pendingDiscovery.length===3')
    assert page.evaluate('pendingDiscovery[1].signal.aborted')
    page.evaluate('''()=>{const result=key=>({draft_id:draftFrom(pendingDiscovery[2].path),state:'RUNNING',total:4,completed:2,found:2,
      expires_at:new Date(Date.now()+1800000).toISOString(),items:[{draft_id:draftFrom(pendingDiscovery[2].path),sequence:2,object_key:key,state:'FOUND'}],next_after:null});
      pendingDiscovery[2].resolve(result('newest'));pendingDiscovery[1].resolve(result('obsolete'))}''')
    page.wait_for_function("document.querySelector('#import-discovery-feedback').textContent.includes('newest')")
    assert 'obsolete' not in page.locator('#import-discovery-feedback').inner_text()


@pytest.mark.parametrize('damage',['draft','item','page','cursor'])
def test_discovery_rejects_mismatched_page_before_revalidation(discovery_page, damage):
    page=discovery_page
    page.evaluate("""damage=>{
      const base=api;
      api=async(path,opts={})=>{
        if(!path.includes('/import-discovery/')||opts.method)return base(path,opts);
        const draft=path.split('?')[0].split('/').pop(),first=path.endsWith('after=0');
        return {draft_id:!first&&damage==='draft'?'other':draft,state:first?'RUNNING':'COMPLETED',
          total:3,completed:first?1:3,found:1,expires_at:new Date(Date.now()+1800000).toISOString(),
          next_after:first||damage==='cursor'?1:null,items:[{object_key:first?'confirmed':'wrong',
            sequence:first||damage==='page'?1:2,draft_id:!first&&damage==='item'?'other':draft,state:'FOUND'}]};
      };
    }""",damage)
    page.locator('[data-discover]').click()
    page.locator('[data-more]').click()
    page.wait_for_function("document.querySelector('[data-discovery-error]')||!raijinImportDiscovery.pending()")
    assert page.evaluate('raijinImportDiscovery.pending()')
    assert 'confirmed' in page.locator('#import-discovery-feedback').inner_text()
    assert not page.evaluate('importPipelinePayload().discovery_draft_id')


def test_invalid_status_keeps_last_confirmed_results_and_pending_state(discovery_page):
    page=discovery_page
    page.evaluate('''()=>{const original=api;window.statusCalls=0;
      api=async(path,options={})=>{
        if(!path.includes('/import-discovery/')||options.method)return original(path,options);
        if(++statusCalls===1)return {draft_id:draftFrom(path),state:'RUNNING',total:4,completed:1,found:1,
          expires_at:new Date(Date.now()+1800000).toISOString(),items:[{draft_id:draftFrom(path),sequence:1,object_key:'confirmed',state:'FOUND'}],next_after:1};
        return {state:'COMPLETED',items:[]};
      }}''')
    page.locator('[data-discover]').click()
    page.locator('[data-more]').click()
    page.wait_for_function("document.querySelector('#import-discovery-feedback').textContent.includes('Resposta de acompanhamento inválida')")
    assert 'confirmed' in page.locator('#import-discovery-feedback').inner_text()
    assert 'Última resposta recebida em' in page.locator('#import-discovery-feedback').inner_text()
    assert page.evaluate('raijinImportDiscovery.pending()')
    assert not page.evaluate('importPipelinePayload().discovery_draft_id')


def test_slow_status_shows_progress_and_clears_on_modal_close(discovery_page):
    page=discovery_page
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{const original=api, set=window.setTimeout;
      window.discoveryTimers=[];
      window.setTimeout=(fn,ms,...args)=>ms>=120000?(discoveryTimers.push({fn,ms}),set(()=>{},ms)):set(fn,ms,...args);
      api=async(path,options={})=>{
        if(path.includes('/import-discovery/')&&!options.method)return new Promise(()=>{});
        return original(path,options);
      }}''')
    page.locator('[data-discover]').click()
    page.wait_for_function('discoveryTimers.some(timer=>timer.ms===120000)')
    page.evaluate("discoveryTimers.find(timer=>timer.ms===120000).fn()")
    assert page.locator('[data-panel-read-progress]').is_visible()
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.wait_for_function("!document.querySelector('[data-panel-read-progress]')")
