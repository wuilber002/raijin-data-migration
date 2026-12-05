"""Real Chromium checks for configuration history, edits and queued-only removal."""
import json
import os
from pathlib import Path

import pytest
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def test_history_edit_delete_and_stale_source_use_real_modal_and_json(tmp_path):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  <section id="wave-configuration-entry"')
    markup=shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>',start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(viewport=dict(width=1280,height=900))
        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
        prerequisites=''.join(f'<button id="{key}"></button>' for key in ('source-validate-destination','source-edit-action','source-discovery-action','waves-queue-all'))
        page.set_content(f'<html><head><style>{production_styles(shell)}</style></head><body>{markup}{prerequisites}</body></html>')
        page.evaluate('''() => {
          window.selectedSource=34;window.sources=[{id:34,name:'varstation-static',pipeline_wave_creation_locked:true}];
          window.raijinConsoleRole='OPERATOR';window.calls=[];window.notes=[];
          window.$=selector=>document.querySelector(selector);window.fmt=String;window.bytes=value=>value+' B';
          window.raijinLocale=()=> 'pt-BR';window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};
          window.showWaveCreationMethod=()=>{};window.say=value=>notes.push(value);window.ask=async()=>true;
          window.previewAutomaticWaves=window.previewPrefixWaves=window.previewPrioritizedWaveImport=window.previewImportPipelineFile=window.previewDynamicWaves=()=>{};
          window.escape=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          const parameters={max_bytes:5*1024**4,size_unit:'TB',restore_days:7,restore_tier:'BULK',transfer_strategy:'AS_OBJECTS_AVAILABLE',storage_class:'',prefix:''};
          window.items=[
            {id:1,source_id:34,mode:'import-pipeline',pipeline_run_id:49,revision:1,created_at:'2026-12-05T10:00:00Z',parameters:{...parameters},initial_parameters:{...parameters,import_objects:16008},status:'IN_PROGRESS',wave_count:3,can_edit:true,can_delete:false},
            {id:2,source_id:34,mode:'import-pipeline',pipeline_run_id:50,revision:1,parameters:{...parameters},initial_parameters:{...parameters,import_objects:1288},status:'QUEUED',wave_count:0,queued_behind_run_id:49,can_edit:true,can_delete:true},
            {id:3,source_id:34,mode:'manual',revision:1,parameters:{...parameters,name:'<img src=x onerror=alert(1)>'},initial_parameters:{},status:'GENERATED',wave_count:1,can_edit:false,can_delete:false}
          ];
          window.api=async(path,options={})=>{
            window.calls.push({path,options});
            if(options.method==='PUT'){
              const body=JSON.parse(options.body),item=items.find(item=>path.endsWith('/'+item.id));
              item.parameters={...item.parameters,...body};item.revision++;return item;
            }
            if(options.method==='DELETE'){items=items.filter(item=>!path.includes('/'+item.id+'?'));return {removed:true};}
            if(window.delayRead)return new Promise(resolve=>window.completeRead=()=>resolve({items:window.items,next_before_id:null}));
            return {source_id:34,items:window.items,next_before_id:null};
          };
        }''')
        for name in ('syncSourceDependentControls','showWaveCreationMethod'):
            offset=shell.index(f'function {name}(')
            page.add_script_tag(content=shell[offset:shell.index('\n',offset)])
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        page.get_by_role('button',name='Configurar onda',exact=True).click()
        assert page.locator('[data-config-edit]').count()==2
        assert page.locator('[data-config-delete]').count()==1
        assert page.locator('#wave-configurations-list img').count()==0
        page.locator('[data-config-edit="1"]').click()
        assert page.locator('#wave-configuration-size').input_value()=='5'
        assert page.locator('#wave-configuration-unit').input_value()=='TB'
        assert page.locator('#wave-configuration-edit-form input,#wave-configuration-edit-form select').count()==5
        page.locator('#wave-configuration-size').fill('700')
        page.locator('#wave-configuration-unit').select_option('GB')
        page.locator('#wave-configuration-days').fill('9')
        page.locator('#wave-configuration-tier').select_option('STANDARD')
        page.locator('#wave-configuration-strategy').select_option('AFTER_ALL_RESTORED')
        page.get_by_role('button',name='Salvar configuração',exact=True).click()
        page.wait_for_function("window.calls.some(call=>call.options.method==='PUT')")
        put=page.evaluate("window.calls.find(call=>call.options.method==='PUT')")
        assert put['path']=='/api/sources/34/wave-configurations/1'
        assert put['options']['headers']['content-type']=='application/json'
        assert json.loads(put['options']['body'])==dict(revision=1,max_bytes=700*1024**3,size_unit='GB',restore_days=9,restore_tier='STANDARD',transfer_strategy='AFTER_ALL_RESTORED')
        page.locator('[data-config-delete="2"]').click()
        page.wait_for_function("window.calls.some(call=>call.options.method==='DELETE')")
        assert page.evaluate("window.calls.find(call=>call.options.method==='DELETE').path")=='/api/sources/34/wave-configurations/2?revision=1'
        page.get_by_role('button',name='Nova configuração',exact=True).click()
        assert page.locator('#wave-creation-card').is_visible()
        assert page.locator('#import-pipeline-wave-form').is_visible()
        assert not page.locator('#wave-creation-empty').is_visible()
        assert page.locator('#wave-creation-method').is_enabled()
        assert page.locator('#wave-creation-method option[value=manual]').is_disabled()
        assert not page.locator('#wave-creation-method option[value=dynamic]').is_disabled()
        for width in (1280,390):
            page.set_viewport_size(dict(width=width,height=900))
            assert page.locator('#wave-configurations-modal .modal-panel').evaluate('(node)=>node.getBoundingClientRect().right')<=width+1
            page.screenshot(path=str(tmp_path/f'wave-configurations-{width}.png'))
        # Parse every production inline script, not just the isolated extension.
        from html.parser import HTMLParser
        class Scripts(HTMLParser):
            def __init__(self):super().__init__();self.inside=False;self.items=[]
            def handle_starttag(self,tag,attrs):self.inside=tag=='script' and 'src' not in dict(attrs)
            def handle_endtag(self,tag):
                if tag=='script':self.inside=False
            def handle_data(self,data):
                if self.inside:self.items.append(data)
        scripts=Scripts();scripts.feed(shell)
        for script in scripts.items:page.evaluate('(script)=>{new Function(script)}',script)
        page.evaluate('window.delayRead=true;void loadWaveConfigurations()')
        page.evaluate('window.selectedSource=99;syncSourceDependentControls();window.completeRead()')
        assert not page.locator('#wave-configurations-modal').is_visible()
        assert not errors,errors
        print('browser_screenshots='+str(tmp_path))
        browser.close()
