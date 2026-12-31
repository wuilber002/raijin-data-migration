"""Real Chromium checks for configuration history, edits and queued-only removal."""
import json
import os
from pathlib import Path

import pytest
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def test_real_api_exposes_busy_header_for_managed_total():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        def serve(route):
            if route.request.url.endswith('/'):
                return route.fulfill(content_type='text/html',body='<main></main>')
            return route.fulfill(status=429,content_type='application/json',
                headers={'X-Raijin-Error-Code':'READ_ADMISSION_BUSY','Retry-After':'5'},
                body=json.dumps({'detail':'Aguardando vaga'}))
        page.route('http://raijin.test/**',serve)
        page.goto('http://raijin.test/')
        page.evaluate('''() => {
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;
          window.API_READ_TIMEOUT_MS=30000;window.sourceCatalogRevision=0;
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.consoleCsrfToken=()=> 'csrf';window.apiErrorMessage=value=>String(value);
        }''')
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        result=page.evaluate('''async()=>{try {await api('/api/sources/7/wave-configurations/3/data-totals?managed_read=true',
          {method:'POST'});return null;}catch(error){return {status:error.status,code:error.code,message:error.message}}}''')
        assert result == {'status':429,'code':'READ_ADMISSION_BUSY','message':'Aguardando vaga'}
        browser.close()


def test_history_edit_delete_and_stale_source_use_real_modal_and_json(tmp_path):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  <div id="wave-configuration-entry"')
    markup=shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>',start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(viewport=dict(width=1280,height=900))
        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
        prerequisites=''.join(f'<button id="{key}"></button>' for key in ('source-validate-destination','source-edit-action','source-discovery-action','waves-queue-all'))
        prerequisites+='<div class="source-actions"></div><div id="source-summary"></div>'
        page.set_content(f'<html><head><style>{production_styles(shell)}</style></head><body>{markup}{prerequisites}</body></html>')
        page.evaluate('''() => {
          window.selectedSource=34;window.sources=[{id:34,name:'varstation-static',pipeline_wave_creation_locked:true}];
          window.raijinConsoleRole='OPERATOR';window.calls=[];window.notes=[];
          window.$=selector=>document.querySelector(selector);window.fmt=String;window.bytes=value=>value+' B';
          window.raijinLocale=()=> 'pt-BR';window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};
          window.addSourceCostButton=()=>{};
          window.showWaveCreationMethod=()=>{};window.say=value=>notes.push(value);window.ask=async()=>true;
          window.previewAutomaticWaves=window.previewPrefixWaves=window.previewPrioritizedWaveImport=window.previewImportPipelineFile=window.previewDynamicWaves=()=>{};
          window.escape=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          const parameters={max_bytes:5*1024**4,size_unit:'TB',restore_days:7,restore_tier:'BULK',transfer_strategy:'AS_OBJECTS_AVAILABLE',storage_class:'',prefix:''};
          window.items=[
            {id:1,source_id:34,mode:'import-pipeline',pipeline_run_id:49,revision:1,created_at:'2026-12-05T10:00:00Z',parameters:{...parameters},initial_parameters:{...parameters,import_objects:16008},data_totals:{objects:16008,size_bytes:35*1024**4},status:'IN_PROGRESS',wave_count:3,can_edit:true,can_delete:false},
            {id:2,source_id:34,mode:'import-pipeline',pipeline_run_id:50,revision:1,parameters:{...parameters},initial_parameters:{...parameters,import_objects:1288},data_totals:{objects:1288,size_bytes:0},status:'QUEUED',wave_count:0,queued_behind_run_id:49,can_edit:true,can_delete:true},
            {id:3,source_id:34,mode:'manual',revision:1,parameters:{...parameters,name:'<img src=x onerror=alert(1)>'},initial_parameters:{},data_totals:{objects:1,size_bytes:12},status:'GENERATED',wave_count:1,can_edit:false,can_delete:false},
            {id:4,source_id:34,mode:'dynamic',pipeline_run_id:51,revision:1,parameters:{...parameters},initial_parameters:{},status:'QUEUED',wave_count:0,can_edit:null,can_delete:false}
          ];
          window.api=async(path,options={})=>{
            window.calls.push({path,options});
            if(options.method==='POST'&&path.split('?')[0].endsWith('/9/data-totals')){
              window.busyCount=(window.busyCount||0)+1;
              if(window.busyCount<=2){const error=Error('aguardando vaga');error.status=429;error.code='READ_ADMISSION_BUSY';throw error;}
              return {objects:9,size_bytes:18};
            }
            if(options.method==='POST'&&path.split('?')[0].endsWith('/10/data-totals')){
              const error=Error('aguardando vaga');error.status=429;error.code='READ_ADMISSION_BUSY';throw error;
            }
            if(options.method==='POST'&&path.split('?')[0].endsWith('/11/data-totals')){
              const error=Error('limite externo');error.status=429;error.code='OTHER_LIMIT';throw error;
            }
            if(options.method==='POST'&&path.split('?')[0].endsWith('/5/data-totals')){
              if(window.failTotals)throw new Error('banco ocupado');
              return {objects:42,size_bytes:84,scope:'selection'};
            }
            if(options.method==='POST'&&path.split('?')[0].endsWith('/6/data-totals'))return new Promise(resolve=>window.finishSix=()=>resolve({objects:6,size_bytes:12}));
            if(options.method==='POST'&&path.split('?')[0].endsWith('/7/data-totals'))return {objects:7,size_bytes:14};
            if(options.method==='POST'&&path.split('?')[0].endsWith('/8/data-totals')){
              if(path.includes('/sources/34/'))return new Promise(resolve=>window.finishOldSource=()=>resolve({objects:34,size_bytes:34}));
              return {objects:99,size_bytes:99};
            }
            if(options.method==='POST'&&path.split('?')[0].endsWith('/4/data-totals'))return new Promise(resolve=>{
              window.completeTotals=()=>{const data={objects:7654322,size_bytes:Math.round(1.27*1024**5),scope:'selection'};items.find(item=>item.id===4).data_totals=data;resolve(data);};
            });
            if(options.method==='PUT'){
              const body=JSON.parse(options.body),item=items.find(item=>path.endsWith('/'+item.id));
              item.parameters={...item.parameters,...body};item.revision++;return item;
            }
            if(options.method==='DELETE'){items=items.filter(item=>!path.includes('/'+item.id+'?'));return {removed:true};}
            if(window.failRead)throw new Error('falha simulada');
            if(window.delayRead)return new Promise(resolve=>window.completeRead=()=>resolve({items:window.items,next_before_id:null}));
            return {source_id:34,items:window.items,next_before_id:null};
          };
        }''')
        # Use the real application formatters, including grouping and PB units.
        for name in ('fmt','bytes'):
            formatter=next(line for line in shell.splitlines() if line.startswith(f'const {name} ='))
            page.add_script_tag(content=formatter.replace(f'const {name} =',f'window.{name} =',1))
        for name in ('syncSourceDependentControls','showWaveCreationMethod'):
            offset=shell.index(f'function {name}(')
            page.add_script_tag(content=shell[offset:shell.index('\n',offset)])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/action-menu.js').read_text())
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        assert page.locator('#wave-creation-card').count()==1
        assert page.locator('#wave-configurations-modal #wave-creation-card').count()==1
        assert not page.locator('#wave-creation-card').is_visible()
        page.evaluate('window.delayRead=true')
        page.locator('#source-action-menu > summary').click()
        page.locator('#wave-configure-open').click()
        page.wait_for_function("typeof window.completeRead==='function'")
        assert page.locator('#wave-configurations-read-status').inner_text() == 'Carregando configurações…'
        page.evaluate("""()=> {
          window.t=key=>key==='incrementalConfig.read.loading'?'Loading configurations…':key;
          document.dispatchEvent(new Event('raijin:language-changed'));
        }""")
        assert page.locator('#wave-configurations-read-status').inner_text() == 'Loading configurations…'
        page.evaluate("delete window.t;document.dispatchEvent(new Event('raijin:language-changed'))")
        assert page.locator('#wave-configurations-read-status').inner_text() == 'Carregando configurações…'
        page.evaluate('window.delayRead=false;window.completeRead()')
        page.locator('[data-config-data="1"]').wait_for()
        assert page.locator('#wave-configurations-list th').all_text_contents()==['Configuração','Dados','Estado','Parâmetros','Ações']
        assert page.locator('[data-config-data="1"]').inner_text()=='Arquivos: 16.008\nTamanho: 35 TB'
        assert 'Tamanho: 0 B' in page.locator('[data-config-data="2"]').inner_text()
        assert page.locator('[data-config-data="1"] div').evaluate_all('(nodes)=>nodes[0].getBoundingClientRect().left===nodes[1].getBoundingClientRect().left')
        page.wait_for_function("typeof window.completeTotals==='function'")
        assert 'Calculando seleção total' in page.locator('[data-config-data="4"]').inner_text()
        page.evaluate('()=>loadWaveConfigurations()')
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/4/data-totals')).length")==1
        page.evaluate('completeTotals()')
        page.wait_for_function("document.querySelector('[data-config-data=\"4\"]').textContent.includes('7.654.322')")
        assert 'Tamanho: 1,27 PB' in page.locator('[data-config-data="4"]').inner_text()
        catalogs={lang:json.loads(Path(f'app/static/locales/{lang}.json').read_text())
                  for lang in ('en-US','pt-BR')}
        page.evaluate(r'''async catalogs=>{
          window.originalLocale=window.raijinLocale;
          window.lang='en-US';window.raijinLocale=()=>lang;
          window.t=(key,args={})=>(catalogs[lang][key]||args.defaultValue||key).replace(/{{(\w+)}}/g,(_,k)=>args[k]??'');
          Object.defineProperty(navigator,'clipboard',{configurable:true,value:{writeText:text=>window.copied=text}});
          window.raijinConsoleRole='ADMIN';
          items[0].express_import={scope:'test',progress:{total:1300,total_bytes:1024,confirmed:0,confirmed_bytes:0,
            active_wave:150,remaining_waves:2,capacity_bytes:512,observed_at:'2026-12-05T10:00:00Z',
            issues:[{provider:'AWS',code:'AccessDenied',request_id:'test-42',message:'<img src=x> Denied'}]}};
          await loadWaveConfigurations();
        }''',catalogs)
        panel=page.locator('.p0-progress')
        revoke=page.locator('[data-p0-action="revoke"]')
        state,action=revoke.locator('xpath=ancestor::td').inner_text().splitlines()
        assert state.endswith(' P0') and action=='Revoke P0'
        assert 'OCI receipts' in panel.inner_text() and '#150' in panel.inner_text()
        assert '1,300' in panel.inner_text() and '0 · 0 B' in panel.inner_text()
        assert not panel.locator('img').count()
        panel.locator('[data-p0-copy]').click()
        assert 'test-42' in page.evaluate('window.copied')
        page.evaluate("window.lang='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Recibos OCI' in panel.inner_text() and '1.300' in panel.inner_text()
        page.evaluate('''async()=>{
          window.raijinConsoleRole='OPERATOR';
          delete items[0].express_import;delete window.t;window.raijinLocale=window.originalLocale;
          await loadWaveConfigurations();
        }''')
        assert not panel.count()
        page.evaluate('''async()=>{
          window.originalNow=Date.now;window.testNow=Date.now();Date.now=()=>window.testNow;
          window.failTotals=true;window.items.push({...items[3],id:5,data_totals:null});
          await loadWaveConfigurations();
        }''')
        page.wait_for_function("document.querySelector('[data-config-data=\"5\"]')?.textContent.includes('banco ocupado')")
        page.evaluate('async()=>{await loadWaveConfigurations()}')
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/5/data-totals')).length")==1
        assert 'cinco minutos' in page.locator('[data-config-data="5"]').inner_text()
        page.evaluate('''async()=>{window.failTotals=false;window.testNow+=300001;await loadWaveConfigurations()}''')
        page.wait_for_function("document.querySelector('[data-config-data=\"5\"]')?.textContent.includes('42')")
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/5/data-totals')).length")==2
        page.evaluate('Date.now=window.originalNow;window.items=items.filter(item=>item.id!==5)')
        page.evaluate('''async()=>{const timer=window.setTimeout;window.oldBusyTimer=timer;
          window.busyClock=Date.now();Date.now=()=>window.busyClock;
          window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<6000){window.retryBusy=fn;return timer(()=>{},ms)}
            if(ms>=10000&&ms<11000){window.retryBusySecond=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
          window.items.push({...items[3],id:9,data_totals:null});await loadWaveConfigurations();}''')
        page.wait_for_function("typeof retryBusy==='function' && document.querySelector('[data-config-data=\"9\"]')?.textContent.includes('Aguardando vaga')")
        page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:true});retryBusy()")
        page.wait_for_timeout(50)
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/9/data-totals')).length")==1
        page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,value:false});document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_timeout(50)
        assert page.evaluate('window.busyCount') == 1
        page.evaluate('window.busyClock+=6001;retryBusy()')
        page.wait_for_function("typeof retryBusySecond==='function' && window.busyCount===2")
        page.evaluate('window.busyClock+=11001;retryBusySecond()')
        page.wait_for_function("document.querySelector('[data-config-data=\"9\"]')?.textContent.includes('18 B')")
        page.evaluate('''async()=>{delete document.hidden;window.items=items.filter(item=>item.id!==9);
          window.retryBusy=null;window.items.push({...items[3],id:10,data_totals:null});await loadWaveConfigurations()}''')
        page.wait_for_function("typeof retryBusy==='function' && document.querySelector('[data-config-data=\"10\"]')?.textContent.includes('Aguardando vaga')")
        page.evaluate("document.querySelector('#wave-configurations-modal').classList.add('hidden');retryBusy()")
        page.wait_for_timeout(50)
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/10/data-totals')).length")==1
        page.evaluate("document.querySelector('#wave-configurations-modal').classList.remove('hidden')")
        page.evaluate('window.selectedSource=99;retryBusy()')
        page.wait_for_timeout(50)
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/10/data-totals')).length")==1
        page.evaluate('''async()=>{window.selectedSource=34;window.retryBusy=null;window.items=items.filter(item=>item.id!==10);
          window.items.push({...items[3],id:11,data_totals:null});await loadWaveConfigurations()}''')
        page.wait_for_function("document.querySelector('[data-config-data=\"11\"]')?.textContent.includes('limite externo')")
        assert page.evaluate('window.retryBusy') is None
        assert 'cinco minutos' in page.locator('[data-config-data="11"]').inner_text()
        page.evaluate('Date.now=window.originalNow;window.setTimeout=window.oldBusyTimer;window.items=items.filter(item=>item.id!==11)')
        page.evaluate('''async()=>{
          window.items.push({...items[3],id:6,data_totals:null},{...items[3],id:7,data_totals:null});
          await loadWaveConfigurations();
        }''')
        page.wait_for_function("typeof window.finishSix==='function'")
        page.evaluate('''()=>{Object.defineProperty(document,'hidden',{configurable:true,value:true});finishSix()}''')
        page.wait_for_timeout(100)
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/7/data-totals')).length")==0
        page.evaluate('''()=>{Object.defineProperty(document,'hidden',{configurable:true,value:false});document.dispatchEvent(new Event('visibilitychange'))}''')
        page.wait_for_function("document.querySelector('[data-config-data=\"7\"]')?.textContent.includes('7')")
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/7/data-totals')).length")==1
        page.evaluate('delete document.hidden;window.items=items.filter(item=>item.id!==6&&item.id!==7)')
        page.evaluate('window.delayRead=true;void loadWaveConfigurations()')
        page.wait_for_function("typeof window.completeRead==='function'")
        assert page.locator('[data-config-data="1"]').is_visible()
        assert page.locator('#wave-configurations-read-status').inner_text() == 'Atualizando configurações…'
        assert page.locator('[data-config-edit="1"]').is_disabled()
        assert page.locator('#wave-configurations-refresh').is_disabled()
        page.evaluate('window.delayRead=false;window.completeRead()')
        page.wait_for_function("!document.querySelector('[data-config-edit=\"1\"]').disabled")
        page.evaluate('window.failRead=true;void loadWaveConfigurations()')
        page.wait_for_function("document.querySelector('#wave-configurations-read-status')?.textContent.includes('dados anteriores preservados')")
        assert page.locator('[data-config-data="1"]').is_visible()
        assert page.locator('[data-config-edit="1"]').is_disabled()
        page.evaluate('async()=>{window.failRead=false;await loadWaveConfigurations()}')
        page.evaluate('''()=>{const original=window.api,timer=window.setTimeout;window.listAttempts=0;
          window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.retryList=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
          window.api=async(path,options={})=>{if(!options.method&&path.includes('/wave-configurations')){
            if(++listAttempts===1){const error=Error('temporário');error.status=503;throw error}}
            return original(path,options)};
          void loadWaveConfigurations();}''')
        page.wait_for_function('typeof retryList === "function"')
        assert page.locator('[data-config-data="1"]').is_visible()
        assert page.locator('[data-config-edit="1"]').is_disabled()
        page.evaluate('retryList()')
        page.wait_for_function('listAttempts===2 && !document.querySelector(\'[data-config-edit="1"]\').disabled')
        assert 'Parcial' not in page.locator('[data-config-data="4"]').inner_text()
        assert not page.locator('#wave-creation-card').is_visible()
        assert page.locator('[data-config-edit]').count()==2
        assert 'Edição não verificada' in page.locator('#wave-configurations-list').inner_text()
        assert page.locator('[data-config-edit="4"]').count()==0
        assert page.locator('[data-config-delete]').count()==1
        assert page.locator('#wave-configurations-list img').count()==0
        # Shared slots do not pretend the previous transfer is a FIFO gate.
        page.evaluate('''async()=>{const item=items.find(item=>item.id===2);
          item.queued_behind_run_id=null;item.scheduling_policy='SOURCE_IMPORT_POOL';
          await loadWaveConfigurations();}''')
        assert 'Aguarda vaga/agendador da source' in page.locator('#wave-configurations-list').inner_text()
        page.evaluate('''async()=>{items.find(item=>item.id===2).source_blocked_by_run_id=49;
          await loadWaveConfigurations();}''')
        assert 'Bloqueio/validação no pipeline #49' in page.locator('#wave-configurations-list').inner_text()
        assert 'Aguarda vaga/agendador da source' not in page.locator('#wave-configurations-list').inner_text()
        page.locator('[data-config-edit="1"]').click()
        assert page.locator('#wave-configuration-size').input_value()=='5'
        assert page.locator('#wave-configuration-unit').input_value()=='TB'
        assert page.locator('#wave-configuration-edit-form input,#wave-configuration-edit-form select').count()==8
        page.locator('#wave-configuration-description').fill('Updated description')
        assert page.locator('#wave-configuration-base-name').is_editable()
        assert page.locator('#wave-configuration-edit-form .wave-name-counter').is_disabled()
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
        assert json.loads(put['options']['body'])==dict(revision=1,wave_name='',description='Updated description',max_bytes=700*1024**3,size_unit='GB',restore_days=9,restore_tier='STANDARD',transfer_strategy='AFTER_ALL_RESTORED')
        page.locator('[data-config-delete="2"]').click()
        page.wait_for_function("window.calls.some(call=>call.options.method==='DELETE')")
        assert page.evaluate("window.calls.find(call=>call.options.method==='DELETE').path")=='/api/sources/34/wave-configurations/2?revision=1'
        page.get_by_role('button',name='Nova configuração',exact=True).click()
        assert page.locator('#wave-creation-card').is_visible()
        assert page.locator('#dynamic-wave-form').is_visible()
        assert page.locator('#dynamic-wave-form .wave-storage-class').is_visible()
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
        page.evaluate('''async()=>{
          window.sources.push({id:99,name:'outra source'});
          window.items.push({...items.find(item=>item.id===3),id:8,data_totals:null});
          await loadWaveConfigurations();
        }''')
        page.wait_for_function("typeof window.finishOldSource==='function'")
        page.evaluate('''async()=>{
          window.selectedSource=99;syncSourceDependentControls();
          window.items=[{...items.find(item=>item.id===8),source_id:99,data_totals:null}];
          openWaveConfigurations();
        }''')
        page.wait_for_selector('[data-config-data="8"]')
        page.evaluate('finishOldSource()')
        page.wait_for_function("document.querySelector('[data-config-data=\"8\"]')?.textContent.includes('99')")
        assert page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.split('?')[0].endsWith('/8/data-totals')).map(call=>call.path)")==[
          '/api/sources/34/wave-configurations/8/data-totals?managed_read=true','/api/sources/99/wave-configurations/8/data-totals?managed_read=true']
        page.evaluate('''()=>{closeModal('#wave-configurations-modal');window.selectedSource=34;openWaveConfigurations()}''')
        page.evaluate('window.delayRead=true;void loadWaveConfigurations()')
        page.evaluate('window.selectedSource=99;syncSourceDependentControls();window.completeRead()')
        assert not page.locator('#wave-configurations-modal').is_visible()
        assert not page.locator('#wave-creation-card').is_visible()
        assert not errors,errors
        print('browser_screenshots='+str(tmp_path))
        browser.close()


def test_source_actions_match_reference_layout_and_survive_refresh(tmp_path):
    """Exercise production summary, action creators and ordering in Chromium."""
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  <div id="wave-configuration-entry"')
    modal=shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>',start)]
    def line(prefix):
        offset=shell.index(prefix)
        return shell[offset:shell.index('\n',offset)]
    arrival_start=shell.rfind('  (()=>{',0,shell.index('    let sourceCompletionAvailable=false;'))
    arrival=shell[arrival_start:shell.index('\n  })();',arrival_start)+len('\n  })();')]
    drain_start=shell.index('  // Continuous-transfer admission controls')
    drain=shell[drain_start:shell.index('</script>',drain_start)]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(viewport=dict(width=1470,height=950))
        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
        page.set_content(f'''<html><head><style>{production_styles(shell)}</style></head><body>
          <main class="view active"><section class="card"><h2>Fontes e inventário</h2>
          {line('    <div class="row source-actions">')}
          <div id="source-context-tags"></div><div id="source-summary"></div><div id="source-exports"></div>
          </section><section class="card"><h2>Ondas</h2></section></main>{modal}</body></html>''')
        page.evaluate('''() => {
          window.$=selector=>document.querySelector(selector);
          window.selectedSource=34;window.sources=[{id:34,name:'varstation-static',s3_bucket:'varstation-static',
            destination_bucket:'varstation-static',aws_region:'us-east-1',aws_connection_label:'Varstation'}];
          window.costEstimationEnabled=true;window.raijinConsoleRole='OPERATOR';window.calls=[];
          window.fmt=value=>Number(value).toLocaleString('pt-BR');window.bytes=()=> '1,27 PB';
          window.escape=String;window.raijinLocale=()=> 'pt-BR';window.duration=String;
          window.discoveryModeLabel=String;window.sourceTransferModeTag=()=>'';window.sourcePrefixList=()=>[];
          window.resetSourceMessages=window.addSourceMessage=window.syncSourceDependentControls=()=>{};
          window.selectSource=async()=>{};
          window.openDiscoveredObjectsModal=()=>calls.push('objects');
          window.showSourceCost=()=>calls.push('cost');window.loadSourceCostTooltip=()=>calls.push('cost-tooltip');
          window.startSourceDeepAudit=()=>calls.push('audit');window.showSourceCompletion=()=>calls.push('result');
          window.openModal=id=>$(id).classList.remove('hidden');window.closeModal=id=>$(id).classList.add('hidden');
          window.say=()=>{};window.ask=async()=>false;
          window.loadHealth=window.loadTasks=window.loadEvents=async()=>{};window.renderTransferQueue=()=>{};
          window.api=async(path)=>{calls.push(path);if(path.includes('/summary'))return {objects:7654322,bytes:1,object_states:{},
            discovery:{status:'DISCOVERED',completed_at:'2026-11-26T15:35:47Z'},pipeline:{status:'IN_PROGRESS'}};
            return {items:[],next_before_id:null}};
          window.readOperationalSourceSummary=id=>api(`/api/sources/${id}/summary?operational=true`);
          window.retainSourceInventoryValues=data=>data;
        }''')
        page.add_style_tag(path='app/static/action-menu.css')
        page.add_script_tag(path='app/static/action-menu.js')
        page.evaluate(r"""catalog=>{
          window.t=(key,values={})=>(catalog[key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",json.loads(Path('app/static/locales/pt-BR.json').read_text()))
        page.add_script_tag(content=shell[shell.index('const costTooltipResults='):shell.index('async function loadCostTooltip(')])
        page.add_script_tag(path='app/static/s3-tier-chart.js')
        page.add_script_tag(content=shell[shell.index('function renderSourceTierChart('):shell.index('function sourceSelectorTags(')])
        page.add_script_tag(content=shell[shell.index('async function loadSummary(){'):shell.index('function destinationReconciliationMarkup(')])
        page.add_script_tag(content=shell[shell.index('function addSourceCostButton()'):shell.index('function auditMinimumTime(')])
        page.add_script_tag(content=arrival+drain)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        page.evaluate('async()=>{await loadSummary();window.originalLaunch=document.querySelector("#wave-configure-open");}')
        assert not errors,errors
        trigger=page.locator('#source-action-menu > summary')
        def check_layout(width):
            page.set_viewport_size(dict(width=width,height=950))
            assert page.locator('.source-actions > :last-child').get_attribute('id')=='source-action-menu'
            assert page.locator('#source-summary button').count()==0
            trigger.click()
            panel=page.locator('#source-summary-actions')
            assert panel.locator('button:visible').count()==7
            assert panel.locator('button').all_text_contents()[:3]==['Deep Audit','Custo','Objetos']
            assert panel.locator('button').last.get_attribute('id')=='source-lifecycle-action'
            box=panel.bounding_box()
            assert 0<=box['x'] and box['x']+box['width']<=width
            page.screenshot(path=str(tmp_path/f'source-actions-{width}.png'))
        assert not page.evaluate("calls.includes('cost-tooltip')")
        for width in (1470,1280,390,320):
            check_layout(width)
            trigger.click()
        for name in ('Objetos','Custo','Deep Audit'):
            trigger.click()
            page.get_by_role('button',name=name,exact=True).click()
        assert all(page.evaluate('(name)=>calls.includes(name)',name) for name in ('objects','cost','audit'))
        page.evaluate('renderTransferQueue({transfer_controls:{global:{state:"RUNNING"},sources:{34:{state:"DRAINED",blocked_by_global:true}}}})')
        assert page.locator('.source-transfer-drain-action').text_content()=='Retomar transferências globais'
        # Cost feature is still optional; its absence must not reorder the others.
        page.evaluate('costEstimationEnabled=false;addSourceCostButton()')
        assert page.locator('.source-cost-action').evaluate('b=>b.hidden')
        for _ in range(3):page.evaluate('async()=>{await loadSummary()}')
        assert page.locator('#wave-configure-open').count()==1
        assert page.evaluate('originalLaunch===document.querySelector("#wave-configure-open")')
        page.evaluate('''()=>{selectedSource='';document.dispatchEvent(new CustomEvent('raijin:source-changed'));
          document.querySelector('#source-summary').textContent='Selecione uma origem.';syncSourceDependentControls();}''')
        assert not page.locator('#wave-configure-open').is_visible()
        page.evaluate('async()=>{selectedSource=34;costEstimationEnabled=true;await loadSummary()}')
        check_layout(1470)
        page.get_by_role('button',name='Configurar onda',exact=True).click()
        assert page.locator('#wave-configurations-modal').is_visible()
        assert not errors,errors
        print('source_action_screenshots='+str(tmp_path))
        browser.close()
