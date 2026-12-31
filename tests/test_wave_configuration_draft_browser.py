"""Abandoned drafts reset fields, file buffers and late async previews."""
import json
import os
from pathlib import Path

import pytest
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    pw=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  <div id="wave-configuration-entry"')
    markup=shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>',start)]
    with pw.sync_playwright() as p:
        browser=p.chromium.launch(headless=True,args=['--no-sandbox'])
        page=browser.new_page(viewport={'width':1280,'height':1000})
        page.route('**/*',lambda route:route.abort())
        page.set_content(f'<style>{production_styles(shell)}</style><div class="source-actions"></div>{markup}<div id="source-summary"></div>')
        catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                    for locale in ('en-US', 'pt-BR')}
        page.evaluate("""catalogs=>{
          window.fixtureLocale='pt-BR';
          window.t=(key,values={})=>(catalogs[fixtureLocale][key]??key).replace(/{{(\w+)}}/g,
            (_,name)=>String(values[name]??''));
        }""", catalogs)
        page.evaluate('''() => {
          window.$=selector=>document.querySelector(selector);window.calls=[];window.notes=[];
          window.selectedSource=34;window.sources=[{id:34,name:'test-source',pipeline_wave_creation_locked:false}];
          window.raijinConsoleRole='OPERATOR';window.raijinLocale=()=>fixtureLocale;
          window.fmt=String;window.bytes=value=>value+' B';window.duration=value=>value+'s';
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
          window.say=value=>notes.push(value);window.ask=async()=>true;window.loadSummary=async()=>{};
          window.addSourceCostButton=()=>{};
          window.syncSourceDependentControls=()=>{
            document.querySelector('#wave-creation-controls').classList.remove('hidden');
            document.querySelector('#wave-creation-empty').classList.add('hidden');
          };
          window.storageClassValue=()=>'';window.storageClassSelectionChanged=()=>{};
          window.finishConfirmation=()=>{};
          window.waveBytes=(size,unit)=>Number($(size).value)*({MB:1024**2,GB:1024**3,TB:1024**4}[$(unit).value]||1);
          // These are actual loaded operational defaults, not HTML defaults.
          document.querySelector('#wave-size').value='6';document.querySelector('#restore-days').value='4';
          for(const select of document.querySelectorAll('.wave-storage-class'))select.add(new Option('Deep Archive','DEEP_ARCHIVE'));
          window.api=async(path,options={})=>{
            calls.push({path,options});
            if(path.endsWith('/waves/dynamic')&&options.method==='POST')return {status:'PLANNED',pipeline_run_id:77};
            if(path.endsWith('/pipeline-runs/77/launch'))return {source_id:34,run_id:77,wave_created:true};
            if(window.delayCreate&&options.method==='POST'&&!path.endsWith('/preview'))return new Promise(resolve=>window.finishCreate=()=>resolve({status:'QUEUED',pipeline_run_id:99}));
            if(path.includes('/preview')||path.includes('dynamic-preview')){
              if(window.delayPreview)return new Promise(resolve=>window.finishPreview=()=>resolve({objects:999,bytes:12345,estimated_waves:99,storage_classes:[],waves:[]}));
              return window.previewResult||{objects:1,bytes:1,estimated_waves:1,storage_classes:[],waves:[]};
            }
            return {items:[],next_before_id:null};
          };
        }''')
        # Global lexical file buffers and actual production readers/serializers.
        page.add_script_tag(content="let importPipelineContent='',prioritizedWaveImportContent='',dynamicPipelineWatchToken=0;")
        start=shell.index('const importPreviewDisplays=new WeakMap();')
        page.add_script_tag(content=shell[start:shell.index('async function previewPrioritizedWaveImport()',start)])
        for prefix in ('const modalStack=[];', "document.addEventListener('keydown',event=>{if(event.key!=='Escape')return;",
                'function showWaveCreationMethod(', 'function previewAutomaticWaves(', 'function previewPrefixWaves(',
                'async function previewWaveSet(', 'function prioritizedWaveImportPayload(',
                'function prioritizedWaveImportPreviewMarkup(', 'async function loadPrioritizedWaveImportFile(',
                'async function previewPrioritizedWaveImport(', 'function importPipelinePayload(',
                'async function loadImportPipelineFile(', 'async function previewImportPipelineFile(', 'function dynamicWaveMaxBytes('):
            offset=shell.index(prefix)
            page.add_script_tag(content=shell[offset:shell.index('\n',offset)])
        offset=shell.index('previewDynamicWaves=async function(){')
        page.add_script_tag(content=shell[offset:shell.index('\n};',offset)+3])
        page.add_script_tag(content=Path('app/static/action-menu.js').read_text())
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        page.add_script_tag(content=Path('app/static/schedule-editor.js').read_text())
        page.add_script_tag(content=Path('app/static/pipeline-filter.js').read_text())
        open_configuration(page)
        page.get_by_role('button',name='Nova configuração',exact=True).click()
        yield page
        browser.close()


def open_configuration(page):
    page.locator('#source-action-menu > summary').click()
    page.locator('#wave-configure-open').click()


def snapshot(page):
    return page.locator('#wave-creation-card input,#wave-creation-card select,#wave-creation-card textarea').evaluate_all(
        "items=>items.map(el=>({id:el.id,value:el.value,checked:el.checked,max:el.getAttribute('max'),unit:el.dataset.unit||null}))")


@pytest.mark.parametrize('method',['priority-import','import-pipeline'])
@pytest.mark.parametrize('state',['empty','empty-file','large','failed','reading'])
def test_import_file_read_states_relocalize_without_rereading_or_submitting(page, method, state):
    page.select_option('#wave-creation-method',method)
    page.evaluate("""state=>{
      window.fileReads=[];window.pendingFiles=[];
      File.prototype.text=function(){
        fileReads.push(this.name);
        if(state==='empty-file')return Promise.resolve('');
        if(state==='failed')return Promise.reject(Error('Private read detail'));
        return new Promise((resolve,reject)=>pendingFiles.push({name:this.name,resolve,reject}));
      };
    }""",state)
    before=page.evaluate('calls.length')
    field=page.locator('#'+method+'-file')
    if state=='empty':
        field.set_input_files([])
    else:
        field.set_input_files({'name':'Private source list.txt','mimeType':'text/plain',
                               'buffer':b'x'*(8*1024*1024+1) if state=='large' else b'' if state=='empty-file' else b's3://test-source/one'})
    target=page.locator('#'+method+'-wave-preview')
    key={'empty':'priorityRequired' if method=='priority-import' else 'required',
         'empty-file':'empty','large':'tooLarge','failed':'failed','reading':'reading'}[state]
    page.wait_for_function("({id,key})=>document.getElementById(id).textContent===t('migrationImportFile.'+key)",
                           arg={'id':method+'-wave-preview','key':key})
    for locale in ('en-US','pt-BR','en-US'):
        page.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        assert target.inner_text()==page.evaluate("key=>t('migrationImportFile.'+key)",key)
    assert page.evaluate('calls.length')==before
    assert page.evaluate('fileReads.length')==int(state in ('reading','failed','empty-file'))
    if state in ('large','failed'):
        assert isinstance(page.evaluate('notes.at(-1)()'),str)
        if state=='failed':
            assert 'Private read detail' in page.evaluate('notes.at(-1)()')
    if state!='empty':
        assert field.evaluate('node=>node.files[0].name')=='Private source list.txt'
    if state=='reading':
        page.evaluate("pendingFiles[0].resolve('s3://test-source/one')")
        page.wait_for_function("id=>!document.getElementById(id).textContent.includes('Reading the selected file')",arg=method+'-wave-preview')
        assert page.evaluate('fileReads.length')==1


@pytest.mark.parametrize('method',['priority-import','import-pipeline'])
@pytest.mark.parametrize('change',['replace','cancel'])
def test_import_file_read_late_completion_cannot_replace_current_file_status(page,method,change):
    page.select_option('#wave-creation-method',method)
    page.evaluate("()=>{window.pendingFiles=[];File.prototype.text=function(){return new Promise(resolve=>pendingFiles.push({name:this.name,resolve}))}}")
    field=page.locator('#'+method+'-file')
    field.set_input_files({'name':'old.txt','mimeType':'text/plain','buffer':b'old'})
    page.wait_for_function('pendingFiles.length===1')
    if change=='replace':
        field.set_input_files({'name':'new.txt','mimeType':'text/plain','buffer':b'new'})
        page.wait_for_function('pendingFiles.length===2')
    else:
        page.evaluate("closeModal('#wave-configurations-modal')")
    before=page.evaluate('calls.length')
    page.evaluate("pendingFiles[0].resolve('s3://test-source/old')")
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.evaluate('calls.length')==before
    target=page.locator('#'+method+'-wave-preview')
    if change=='replace':
        assert target.inner_text()=='Reading the selected file…'
        assert field.evaluate('node=>node.files[0].name')=='new.txt'
        page.evaluate("pendingFiles[1].resolve('s3://test-source/new')")
        page.wait_for_function("calls.some(call=>call.path.endsWith('/prioritized-import/preview'))")
        assert page.evaluate("JSON.parse(calls.find(call=>call.path.endsWith('/prioritized-import/preview')).options.body).content")=='s3://test-source/new'
    else:
        assert field.evaluate('node=>node.files.length')==0
        assert 'Reading the selected file' not in target.text_content()


@pytest.mark.parametrize('method',['automatic','prefix','dynamic'])
def test_estimate_shares_pending_get_and_cancels_on_reset(page,method):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''method=>{
      calls.length=0;window.delayPreview=true;
      document.querySelector('#wave-creation-method').value=method;
      window.path='/api/sources/34/waves/'+(method==='dynamic'?'dynamic-preview':'preview')+'?max_bytes=10';
      window.old=Promise.all([api(path),api(path)]).catch(e=>e.name);
    }''',method)
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].options.managedRead && calls[0].options.readTimeoutMs===0')
    page.evaluate("()=>{window.next=api(path+'0').catch(e=>e.name)}")
    assert page.evaluate('old')=='AbortError'
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].options.signal.aborted')
    page.keyboard.press('Escape')
    assert page.evaluate('next')=='AbortError'
    assert page.evaluate('calls[1].options.signal.aborted')


@pytest.mark.parametrize('mode,endpoint', [
    ('manual', ''), ('automatic', '/automatic'), ('prefix', '/automatic'),
    ('priority-import', '/prioritized-import'), ('dynamic', '/dynamic'),
])
def test_creation_uses_only_visible_description_and_resets_draft(page, mode, endpoint):
    page.set_default_timeout(4000)
    page.select_option('#wave-creation-method', 'dynamic')
    page.fill('#dynamic-wave-description', 'Unrelated draft')
    page.select_option('#wave-creation-method', mode)
    field = page.locator('#wave-creation-card .wave-description-field:visible input')
    assert field.is_editable()
    field.fill('  Description for ' + mode + '  ')
    page.evaluate("""suffix=>api('/api/sources/34/waves'+suffix,{method:'POST',body:'{}'})""", endpoint)
    assert page.evaluate("JSON.parse(calls.find(c=>c.options.method==='POST').options.body).description") == 'Description for ' + mode
    assert page.evaluate("Array.from(document.querySelectorAll('#wave-creation-card .wave-description-field input')).every(n=>!n.value)")


def test_accepted_dynamic_reset_keeps_first_wave_watch_visible(page):
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function setDynamicWaveCreationBusy(')))
    page.add_script_tag(content=shell[shell.index('let dynamicLaunchCopy='):shell.index('previewDynamicWaves=async function()')])
    page.add_script_tag(content=shell[shell.index('async function submitDynamicWaves(){'):shell.index('let automaticWaveContextRevision=')])
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="active"></div>');
      document.querySelector('#wave-creation-method').value='dynamic';
      document.querySelector('#dynamic-wave-base-name').value='Genesys';
      for(const name of ['loadWaves','loadSources','loadPipelineHistory'])window[name]=async()=>{};
      return submitDynamicWaves();
    }""")
    page.wait_for_function("document.querySelector('#continuous-pipeline-launch-status').textContent.includes('primeira wave criada')",timeout=5000)
    assert page.locator('#continuous-pipeline-launch-status').is_visible()
    assert not page.locator('#wave-creation-card').is_visible()
    assert page.evaluate("calls.filter(c=>c.path.endsWith('/launch')).length")==1
    assert page.evaluate("JSON.parse(calls.find(c=>c.path.endsWith('/waves/dynamic')&&c.options.method==='POST').options.body).wave_name") == 'Genesys'


@pytest.mark.parametrize('reason', ['retention','dynamicSize','reloadFilter','empty','unknown'])
def test_dynamic_submission_validation_and_failure_notices_keep_live_locale(page, reason):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""reason=>{
      document.querySelector('#wave-creation-method').value='dynamic';
      document.querySelector('#dynamic-restore-days').value=reason==='retention'?'0':'3';
      document.querySelector('#dynamic-wave-size').value=reason==='dynamicSize'?'0':'1';
      if(reason==='reloadFilter'){
        document.querySelector('#pipeline-filter-enabled').checked=true;delete window.pipelineFilter;
      }
      window.submissions=[];
      window.api=async(path,options)=>{
        submissions.push({path,options});
        throw Error(reason==='empty'?'No discovered objects match this dynamic-wave selection':'Private diagnostic');
      };
      window.previewDynamicWaves=async()=>{};
    }""",reason)
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function setDynamicWaveCreationBusy(')))
    start=shell.index('async function submitDynamicWaves(){')
    page.add_script_tag(content=shell[start:shell.index('let automaticWaveContextRevision=',start)])
    page.evaluate('submitDynamicWaves()')
    assert page.evaluate('submissions.length')==int(reason in ('empty','unknown'))
    for locale in ('en-US','pt-BR'):
        page.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        expected=page.evaluate("""reason=>{
          const copy=(key,values)=>t('incrementalConfig.creation.'+key,values);
          return ['empty','unknown'].includes(reason)?copy('dynamicFailed',
            {details:reason==='empty'?copy('empty'):'Private diagnostic'}):copy(reason);
        }""",reason)
        assert page.evaluate('notes.at(-1)()')==expected
    assert page.evaluate('submissions.length')==int(reason in ('empty','unknown'))


@pytest.mark.parametrize('selection', ['inventory','prefixes','unknown'])
def test_dynamic_submission_localizes_confirmation_and_pending_state_without_extra_post(page, selection):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""selection=>{
      document.querySelector('#wave-creation-method').value='dynamic';
      document.querySelector('#dynamic-wave-base-name').value='Customer draft';
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      sources[0].inventory_objects=selection==='unknown'?null:12345;
      window.pipelineFilter={blocked:()=>false,prefixes:()=>selection==='prefixes'?['Customer/private/','Other/']:undefined};
      for(const name of ['loadWaves','loadSources','loadPipelineHistory','previewDynamicWaves'])window[name]=async()=>{};
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="active"></div><div id="confirm-modal-message"></div><button id="confirm-modal-submit"></button>');
      window.ask=(message,options)=>{
        document.querySelector('#confirm-modal-message').textContent=message;
        document.querySelector('#confirm-modal-submit').textContent=options.confirmLabel;
        return new Promise(resolve=>window.confirmDynamic=resolve);
      };
      window.dynamicPosts=[];
      window.api=async(path,options)=>{
        dynamicPosts.push({path,body:JSON.parse(options.body)});
        return new Promise(resolve=>window.finishDynamic=()=>resolve({status:'QUEUED',pipeline_run_id:77}));
      };
    }""",selection)
    for prefix,end in [('async function confirmLocalizedAction(', 'function openAwsSecretTemplateModal()'),
                       ('let dynamicLaunchCopy=', 'previewDynamicWaves=async function()'),
                       ('async function submitDynamicWaves(){', 'let automaticWaveContextRevision=')]:
        start=shell.index(prefix)
        page.add_script_tag(content=shell[start:shell.index(end,start)])
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function setDynamicWaveCreationBusy(')))
    page.evaluate('window.pendingDynamic=submitDynamicWaves();void 0')
    page.wait_for_function('!!window.confirmDynamic')
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    message=page.locator('#confirm-modal-message').inner_text()
    assert 'Start the continuous pipeline' in message
    if selection=='inventory':
        assert '12,345 object(s)' in message
    elif selection=='prefixes':
        assert 'Filter: 2 prefix(es)' in message and 'Customer/private/' not in message
    else:
        assert 'source inventory' not in message
    assert page.locator('#confirm-modal-submit').inner_text()=='Start continuous pipeline'
    assert page.evaluate('dynamicPosts.length')==0
    page.evaluate('confirmDynamic(true)')
    page.wait_for_function('!!window.finishDynamic')
    assert 'Submitting the continuous pipeline request' in page.locator('#dynamic-wave-preview').inner_text()
    assert page.locator('#wave-create-submit').inner_text()=='Creating waves…'
    assert page.locator('#wave-create-submit').is_disabled()
    assert page.locator('#dynamic-wave-base-name').is_disabled()
    page.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Enviando solicitação' in page.locator('#dynamic-wave-preview').inner_text()
    assert page.locator('#wave-create-submit').inner_text()=='Criando waves…'
    assert page.locator('#wave-create-submit').is_disabled()
    assert page.locator('#dynamic-wave-base-name').is_disabled()
    assert page.evaluate('dynamicPosts.length')==1
    assert page.locator('#dynamic-wave-base-name').input_value()=='Customer draft'
    page.evaluate('finishDynamic();pendingDynamic')
    assert 'cadastrado em fila' in page.locator('#continuous-pipeline-launch-status').inner_text()
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'queued' in page.locator('#continuous-pipeline-launch-status').inner_text()
    assert page.evaluate('dynamicPosts.length')==1


def test_continuous_import_uses_same_optional_name_as_dynamic_pipeline(page):
    page.locator('#wave-creation-method').select_option('dynamic')
    page.locator('#dynamic-wave-base-name').fill('Genesys')
    page.locator('#pipeline-filter-enabled').check()
    page.locator('#pipeline-filter-type').select_option('objects')
    assert page.locator('#dynamic-wave-base-name').input_value() == 'Genesys'
    assert page.evaluate('importPipelinePayload().wave_name') == 'Genesys'


@pytest.mark.parametrize('method', ['automatic','prefix'])
@pytest.mark.parametrize('warning', [False,True])
def test_automatic_and_prefix_estimates_relocalize_cached_and_pending_results(page, method, warning):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""async({method,warning})=>{
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      document.querySelector('#wave-creation-method').value=method;
      document.querySelector('#prefix-wave-prefix').value='Customer/<b>private</b>/';
      window.previewResult={objects:12345,bytes:600,estimated_waves:warning?2345:12,
        max_automatic_waves:1000,oversized_objects:warning?1234:0,
        prefix:method==='prefix'?'Customer/<b>private</b>/':''};
      window.draw=()=>method==='prefix'?previewPrefixWaves():previewAutomaticWaves();
      await draw();
    }""", {'method':method,'warning':warning})
    target=page.locator(f'#{method}-wave-preview')
    assert '12.345 objetos' in target.inner_text()
    if warning:
        assert '1.234 objeto(s)' in target.inner_text()
        assert 'limite de segurança de 1.000' in target.inner_text()
    assert target.locator('.warning').count()==int(warning)
    assert target.locator('.error').count()==int(warning)
    if method=='prefix':
        assert target.locator('code').inner_text()=='Customer/<b>private</b>/'
        assert target.locator('code b').count()==0
    reads=page.evaluate('calls.length')
    for locale,number in [('en-US','12,345 objects'),('pt-BR','12.345 objetos')]:
        page.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        assert number in target.inner_text()
    assert page.evaluate('calls.length')==reads
    page.evaluate("""()=>{
      window.api=path=>{calls.push({path});return new Promise((resolve,reject)=>window.rejectEstimate=reject)};
      window.pendingEstimate=draw();
    }""")
    page.wait_for_function('!!window.rejectEstimate')
    reads=page.evaluate('calls.length')
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Calculating local estimate' in target.inner_text()
    assert 'Previous estimate from' in target.inner_text()
    assert '12,345 objects' in target.inner_text()
    assert page.evaluate('calls.length')==reads
    page.evaluate("rejectEstimate(Error('Private backend diagnostic'));pendingEstimate")
    assert 'Could not calculate the estimate.' in target.inner_text()
    page.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Não foi possível calcular a estimativa.' in target.inner_text()
    assert '12.345 objetos' in target.inner_text()
    assert 'Private backend diagnostic' not in target.inner_text()
    assert page.evaluate('calls.length')==reads


@pytest.mark.parametrize('history', [0, 1234])
def test_dynamic_estimate_switches_locale_and_retains_data_after_failure(page, history):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""async history=>{
      fixtureLocale='pt-BR';window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      sources[0].inventory_objects=12345;
      document.querySelector('#wave-creation-method').value='dynamic';
      document.querySelector('#dynamic-wave-base-name').value='Customer draft';
      window.previewResult={objects:12345,bytes:1234567,estimated_waves:12,historical_samples:history,
        target_transfer_seconds:300,automatic_duration_reserve_seconds:60,
        waves:[{planned_restore_at:'2026-12-29T03:00:00Z',planned_transfer_start_at:'2026-12-30T03:00:00Z',exclusive:true}]};
      await previewDynamicWaves();
    }""", history)
    target=page.locator('#dynamic-wave-preview')
    assert '12.345 objetos' in target.inner_text()
    assert 'Limite por wave:' in target.inner_text()
    assert '1 wave(s) exclusiva(s)' in target.inner_text()
    reads=page.evaluate('calls.length')
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert '12,345 objects' in target.inner_text()
    assert 'First forecast window:' in target.inner_text()
    assert ('1,234 eligible historical' if history else 'Insufficient history') in target.inner_text()
    assert page.evaluate('calls.length')==reads
    page.evaluate("""async()=>{
      window.api=async()=>{throw Error('Private diagnostic')};
      await previewDynamicWaves();
    }""")
    assert 'Previous estimate from' in target.inner_text()
    page.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert '12.345 objetos' in target.inner_text() and 'Estimativa anterior de' in target.inner_text()
    assert 'Private diagnostic' not in target.inner_text()
    assert page.locator('#dynamic-wave-base-name').input_value()=='Customer draft'
    prior=target.inner_text()
    page.evaluate("selectedSource=35;document.dispatchEvent(new Event('raijin:source-changed'))")
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert target.inner_text()==prior


def test_dynamic_preview_uses_inventory_not_rediscovery_delta(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""async()=>{
      document.querySelector('#wave-creation-method').value='dynamic';
      calls.length=0;sources[0].discovery_objects_inserted=1;
      for(const count of [null,100001,-1]){
        sources[0].inventory_objects=count;
        await previewDynamicWaves();
      }
    }""")
    assert page.evaluate('calls.length')==0
    target=page.locator('#dynamic-wave-preview')
    assert 'não depende' in target.inner_text()
    page.evaluate('sources[0].inventory_objects=100000;previewDynamicWaves()')
    assert page.evaluate('calls.length===1 && calls[0].options.managedRead')
    page.evaluate("""()=>{
      window.api=async()=>{throw Object.assign(Error('stale'),{code:'DYNAMIC_PREVIEW_UNAVAILABLE'})};
      return previewDynamicWaves();
    }""")
    assert 'não depende' in target.inner_text() and 'waves previstas' not in target.inner_text()


def test_estimate_keeps_prior_result_only_for_identical_draft(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""()=>{
      document.querySelector('#wave-creation-method').value='automatic';
      window.previewResult={objects:45678,bytes:100,estimated_waves:1};
      return previewAutomaticWaves();
    }""")
    target=page.locator('#automatic-wave-preview')
    assert '45678' in target.inner_text()
    page.evaluate("""()=>{
      window.api=async()=>{throw Error('indisponível')};
      return previewAutomaticWaves();
    }""")
    assert '45678' in target.inner_text() and 'Estimativa anterior de' in target.inner_text()
    page.evaluate("""()=>{
      document.querySelector('#automatic-wave-size').value='2';
      return previewAutomaticWaves();
    }""")
    assert '45678' not in target.inner_text() and 'Não foi possível' in target.inner_text()


def test_waiting_estimate_retries_only_read_and_never_uses_60s_timeout(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{
      calls.length=0;window.timers=[];
      const schedule=window.setTimeout;
      window.setTimeout=(fn,delay,...args)=>{timers.push(delay);return schedule(fn,delay,...args)};
      document.querySelector('#wave-creation-method').value='automatic';
      window.previewResult={raijin_async_read:{state:'WAITING',retry_after_seconds:1}};
      window.estimate=previewAutomaticWaves();
    }''')
    page.wait_for_function('calls.length===1')
    page.evaluate('window.previewResult={objects:48,bytes:100,estimated_waves:1}')
    page.evaluate('estimate')
    assert '48' in page.locator('#automatic-wave-preview').inner_text()
    assert page.evaluate('calls.length===2 && calls.every(c=>!c.options.method) && !timers.includes(60000)')


def test_preview_interceptor_propagates_caller_abort_to_transport(page):
    page.evaluate('''()=>{window.delayPreview=true;window.caller=new AbortController();
      window.pending=api('/api/sources/34/waves/preview?max_bytes=10',{signal:caller.signal})}''')
    page.wait_for_function('typeof finishPreview === "function"')
    page.evaluate('caller.abort()')
    assert page.evaluate('calls.at(-1).options.signal.aborted') is True
    page.evaluate('finishPreview()')
    page.evaluate('pending.catch(()=>{})')


def test_preview_interceptor_preserves_already_aborted_signal(page):
    page.evaluate('''()=>{window.delayPreview=true;window.caller=new AbortController();caller.abort();
      window.pending=api('/api/sources/34/waves/dynamic-preview?max_bytes=10',{signal:caller.signal})}''')
    page.wait_for_function('typeof finishPreview === "function"')
    assert page.evaluate('calls.at(-1).options.signal.aborted') is True
    page.evaluate('finishPreview()')
    page.evaluate('pending.catch(()=>{})')


def test_non_preview_signal_is_not_replaced(page):
    page.evaluate('''()=>{window.caller=new AbortController();window.pending=api('/api/other',{signal:caller.signal})}''')
    page.evaluate('pending')
    assert page.evaluate('calls.at(-1).options.signal===caller.signal') is True


def test_coordinated_preview_releases_on_abort_and_signals_transport(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{window.delayPreview=true;window.caller=new AbortController();
      window.pending=RaijinPanelReads.fetchLong('/api/sources/34/waves/preview?max_bytes=10',
        {signal:caller.signal}).catch(error=>error.name)}''')
    page.wait_for_function('typeof finishPreview === "function"')
    page.evaluate('caller.abort()')
    assert page.evaluate('pending') == 'AbortError'
    assert page.evaluate('calls.at(-1).options.signal.aborted') is True
    page.evaluate('finishPreview()')


@pytest.mark.parametrize('outcome', ['success','duplicate','empty','missing','unknown','size','refresh'])
def test_manual_wave_creation_localizes_receipt_without_touching_name_or_repeating_write(page, outcome):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""outcome=>{
      document.querySelector('#wave-creation-method').value='manual';
      document.querySelector('#wave-name').value='Fechar <literal>';
      document.querySelector('#wave-size').value=outcome==='size'?'0':'1';
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      window.manualWrites=[];
      for(const name of ['loadInventory','loadWaves','loadTasks','loadHealth','loadEvents'])window[name]=async()=>{};
      if(outcome==='refresh')window.loadWaves=async()=>{throw Error('Private refresh detail')};
      window.api=async(path,options)=>{
        manualWrites.push({path,body:JSON.parse(options.body)});
        const detail={duplicate:'Wave name already exists for this source',
          empty:'No discovered objects are available for this wave',missing:'Source not found',unknown:'Private backend detail'};
        if(!['success','refresh'].includes(outcome))throw Error(detail[outcome]);
        return {name:'Fechar <literal>',objects:12345,bytes:600};
      };
    }""",outcome)
    line=next(line for line in reversed(shell.splitlines()) if line.startswith("$('#wave-form').addEventListener"))
    page.add_script_tag(content=line)
    page.evaluate("document.querySelector('#wave-form').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}))")
    page.wait_for_function('count=>notes.length===count',arg=2 if outcome=='refresh' else 1)
    for locale in ('en-US','pt-BR'):
        page.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        expected=page.evaluate("""outcome=>{
          const copy=(key,values)=>t('incrementalConfig.creation.'+key,values);
          if(outcome==='success')return copy('manualCreated',{name:'Fechar <literal>',objects:fmt(12345),size:bytes(600)});
          if(outcome==='size')return copy('manualSize');
          if(outcome==='refresh')return copy('refreshFailed',{details:'Private refresh detail'});
          const key={duplicate:'duplicate',empty:'manualEmpty',missing:'sourceMissing'}[outcome];
          return copy('failed',{details:key?copy(key):'Private backend detail'});
        }""",outcome)
        assert page.evaluate('notes.at(-1)()')==expected
    assert page.evaluate('manualWrites.length')==int(outcome!='size')
    if outcome!='size':
        assert page.evaluate('manualWrites[0].body.name')=='Fechar <literal>'
    assert page.locator('#wave-name').input_value()=='Fechar <literal>'


@pytest.mark.parametrize('reason', ['size','prefix','empty','limit'])
def test_wave_creation_validation_notices_translate_without_submitting(page, reason):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""reason=>{
      document.querySelector('#wave-creation-method').value=reason==='prefix'?'prefix':'automatic';
      document.querySelector('#automatic-wave-size').value=reason==='size'?'0':'10';
      document.querySelector('#prefix-wave-prefix').value='';
      window.submitAutomaticWaveForm=()=>{};
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      window.previewResult={objects:reason==='empty'?0:12,bytes:10,estimated_waves:2000,max_automatic_waves:1000};
      window.ask=()=>{throw Error('Invalid configuration must never open confirmation')};
    }""",reason)
    start=shell.index('let automaticWaveContextRevision=')
    page.add_script_tag(content=shell[start:shell.index("$('#wave-form').addEventListener",start)])
    page.evaluate("reason=>submitAutomaticWaveForm(reason==='prefix')",reason)
    before=page.evaluate('calls.length')
    for locale in ('en-US','pt-BR'):
        page.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        expected=page.evaluate("reason=>t('incrementalConfig.creation.'+reason,{count:fmt(1000)})",reason)
        assert page.evaluate('notes.at(-1)()')==expected
    assert page.evaluate('calls.length')==before
    assert not page.evaluate("calls.some(c=>c.options.method==='POST')")


@pytest.mark.parametrize('is_prefix', [False,True])
def test_wave_creation_confirmation_and_receipt_switch_without_extra_submission(page, is_prefix):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""isPrefix=>{
      document.querySelector('#wave-creation-method').value=isPrefix?'prefix':'automatic';
      document.querySelector('#prefix-wave-prefix').value='Customer/private/';
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      window.previewResult={objects:12345,bytes:600,estimated_waves:12,max_automatic_waves:1000};
      window.submitAutomaticWaveForm=()=>{};
      for(const name of ['loadInventory','loadWaves','loadTasks','loadHealth','loadEvents','previewAutomaticWaves','previewPrefixWaves'])window[name]=async()=>{};
      document.body.insertAdjacentHTML('beforeend','<div id="confirm-modal-message"></div><button id="confirm-modal-submit"></button>');
      window.ask=(message,options)=>{
        document.querySelector('#confirm-modal-message').textContent=message;
        document.querySelector('#confirm-modal-submit').textContent=options.confirmLabel;
        return new Promise(resolve=>window.confirmWave=resolve);
      };
      const original=window.api;
      window.api=async(path,options={})=>{
        if(options.method==='POST'&&path.endsWith('/waves/automatic')){
          calls.push({path,options});return {objects:12345,bytes:600,waves:12};
        }
        return original(path,options);
      };
    }""", is_prefix)
    start=shell.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=shell[start:shell.index('function openAwsSecretTemplateModal()',start)])
    start=shell.index('let automaticWaveContextRevision=')
    page.add_script_tag(content=shell[start:shell.index("$('#wave-form').addEventListener",start)])
    page.evaluate("isPrefix=>{window.action=submitAutomaticWaveForm(isPrefix)}",is_prefix)
    page.wait_for_function('typeof confirmWave==="function"')
    reads=page.evaluate('calls.length')
    assert '12.345 objeto(s)' in page.locator('#confirm-modal-message').inner_text()
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert '12,345 object(s)' in page.locator('#confirm-modal-message').inner_text()
    assert page.locator('#confirm-modal-submit').inner_text()=='Create waves'
    assert page.evaluate('calls.length')==reads
    page.evaluate('confirmWave(true);action')
    assert page.evaluate("calls.filter(c=>c.options.method==='POST').length")==1
    assert '12,345 object(s)' in page.evaluate('notes.at(-1)()')
    page.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert '12.345 objeto(s)' in page.evaluate('notes.at(-1)()')
    assert page.locator('#prefix-wave-prefix').input_value()=='Customer/private/'
    assert page.evaluate("calls.filter(c=>c.options.method==='POST').length")==1


@pytest.mark.parametrize('change', ['source', 'method'])
def test_automatic_wave_confirmation_respects_real_draft_context(page, change):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{
      document.querySelector('#wave-creation-method').value='automatic';
      window.submitAutomaticWaveForm=()=>{};
      window.ask=()=>new Promise(resolve=>window.confirmWave=resolve);
    }''')
    start=shell.index('let automaticWaveContextRevision=')
    page.add_script_tag(content=shell[start:shell.index("$('#wave-form').addEventListener",start)])
    page.evaluate('''()=>{window.action=submitAutomaticWaveForm(false)}''')
    page.wait_for_function('typeof confirmWave === "function"')
    if change=='source':
        page.evaluate("selectedSource=35;document.dispatchEvent(new Event('raijin:source-changed'))")
    else:
        page.evaluate("document.querySelector('#wave-creation-method').value='prefix'")
    page.evaluate('confirmWave(true)')
    page.evaluate('action')
    assert not page.evaluate("calls.some(call=>call.options.method==='POST'&&call.path.endsWith('/waves/automatic'))")


def test_automatic_wave_submission_keeps_real_wrapper_metadata(page):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{
      document.querySelector('#wave-creation-method').value='automatic';
      window.submitAutomaticWaveForm=()=>{};window.ask=async()=>true;
      window.previewResult={objects:5,bytes:100,estimated_waves:2,max_automatic_waves:10000};
      for(const name of ['loadInventory','loadWaves','loadTasks','loadHealth','loadEvents'])window[name]=async()=>{};
      calls.length=0;
    }''')
    start=shell.index('let automaticWaveContextRevision=')
    page.add_script_tag(content=shell[start:shell.index("$('#wave-form').addEventListener",start)])
    page.evaluate('submitAutomaticWaveForm(false)')
    posts=page.evaluate("calls.filter(call=>call.options.method==='POST'&&call.path.endsWith('/waves/automatic'))")
    assert len(posts)==1
    assert 'size_unit' in posts[0]['options']['body']


@pytest.mark.parametrize('exit',['cancel','escape','backdrop','programmatic'])
def test_all_exit_paths_discard_fields_previews_and_unsaved_edit_values(page,exit):
    before=snapshot(page)
    page.evaluate('''() => {
      for(const field of document.querySelectorAll('#wave-creation-card input')){
        if(field.type==='number')field.value='2';else if(field.type!=='file')field.value='abandoned-name-or-prefix';
      }
      for(const field of document.querySelectorAll('#wave-creation-card select'))field.selectedIndex=field.options.length-1;
      document.querySelector('#dynamic-wave-size').dataset.unit='GB';document.querySelector('#dynamic-wave-size').max='10240';
      for(const preview of document.querySelectorAll('#wave-creation-card [id$="-preview"]'))preview.innerHTML='<p>ABANDONED WARNING</p>';
      importPipelineContent='abandoned S3 list';prioritizedWaveImportContent='abandoned priority list';
      document.querySelector('#wave-configuration-days').value='29';
    }''')
    if exit=='cancel':page.get_by_role('button',name='Cancelar',exact=True).click()
    elif exit=='escape':page.keyboard.press('Escape')
    elif exit=='backdrop':page.locator('#wave-configurations-modal').click(position={'x':3,'y':3})
    else:page.evaluate("closeModal('#wave-configurations-modal')")
    assert not page.locator('#wave-configurations-modal').is_visible()
    assert page.evaluate("importPipelineContent===''&&prioritizedWaveImportContent===''")
    open_configuration(page)
    page.get_by_role('button',name='Nova configuração',exact=True).click()
    assert snapshot(page)==before
    assert 'ABANDONED' not in page.locator('#wave-creation-card').inner_text()
    assert page.locator('#wave-configuration-days').input_value()==''
    assert not page.evaluate("calls.some(call=>call.options.method==='PUT'||call.options.method==='DELETE')")


@pytest.mark.parametrize('method,file_id,buffer,preview',[
    ('import-pipeline','import-pipeline-file','importPipelineContent','import-pipeline-wave-preview'),
    ('priority-import','priority-import-file','prioritizedWaveImportContent','priority-import-wave-preview')])
def test_files_and_late_previews_cannot_reappear_after_cancel_and_reopen(page,method,file_id,buffer,preview):
    page.evaluate('window.delayPreview=true')
    page.locator('#wave-creation-method').select_option(method)
    page.locator('#'+file_id).set_input_files({'name':'draft.txt','mimeType':'text/plain','buffer':b's3://test-source/object\n'})
    page.wait_for_function('Boolean(window.finishPreview)')
    assert page.evaluate(buffer)!=''
    page.get_by_role('button',name='Cancelar',exact=True).click()
    assert page.locator('#'+file_id).evaluate('el=>el.files.length')==0
    assert page.evaluate(buffer)==''
    open_configuration(page)
    page.get_by_role('button',name='Nova configuração',exact=True).click()
    page.locator('#wave-creation-method').select_option(method)
    original=page.locator('#'+preview).inner_text()
    page.evaluate('finishPreview()')
    page.wait_for_function('window.calls.length>0')
    assert page.locator('#'+preview).inner_text()==original
    assert '999' not in page.locator('#'+preview).inner_text()
    assert page.evaluate(buffer)==''
    assert page.evaluate('notes')==[]
    assert not page.evaluate("calls.some(call=>call.options.method==='POST'&&!call.path.endsWith('/preview'))")


def test_delayed_file_text_read_cannot_repopulate_the_cleared_buffer(page):
    page.evaluate("() => {File.prototype.text=function(){return new Promise(resolve=>window.finishFile=()=>resolve('s3://test-source/late'))};}")
    page.locator('#wave-creation-method').select_option('import-pipeline')
    page.locator('#import-pipeline-file').set_input_files({'name':'slow.txt','mimeType':'text/plain','buffer':b's3://test-source/late'})
    page.wait_for_function('Boolean(window.finishFile)')
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.evaluate('finishFile()')
    assert page.evaluate("importPipelineContent==='' ")
    assert not page.evaluate("calls.some(call=>call.path.endsWith('/preview'))")


def test_active_source_returns_to_its_initial_allowed_method_without_old_file(page):
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.evaluate('sources[0].pipeline_wave_creation_locked=true')
    open_configuration(page)
    page.get_by_role('button',name='Nova configuração',exact=True).click()
    assert page.locator('#wave-creation-method').input_value()=='dynamic'
    assert not page.is_checked('#pipeline-filter-enabled')
    assert page.locator('#import-pipeline-file').evaluate('el=>el.files.length')==0
    assert page.locator('#wave-creation-method option[value=manual]').is_disabled()


@pytest.mark.parametrize('locked',[False,True])
def test_cancel_import_with_missing_objects_one_tb_and_statistics_starts_clean_next_time(page,locked):
    page.evaluate('''locked=>{
      sources[0].pipeline_wave_creation_locked=locked;syncSourceDependentControls();
      window.previewResult={objects:1284,bytes:2649823022930,estimated_waves:3,
        storage_classes:[{storage_class:'DEEP_ARCHIVE',objects:1284}],
        missing:4,missing_examples:['files/not-in-discovery.vcf.gz']};
    }''',locked)
    page.locator('#wave-creation-method').select_option('import-pipeline')
    initial=snapshot(page)
    initial_preview=page.locator('#import-pipeline-wave-preview').inner_text()
    page.locator('#import-pipeline-file').set_input_files({'name':'wave-1288.txt','mimeType':'text/plain','buffer':b's3://test-source/object\n'})
    page.wait_for_function("document.querySelector('#import-pipeline-wave-preview').textContent.includes('DEEP_ARCHIVE: 1284')")
    page.locator('#dynamic-wave-size').fill('1')
    page.locator('#dynamic-wave-size').dispatch_event('change')
    page.wait_for_function("calls.filter(call=>call.path.endsWith('/preview')).length>=2")
    assert page.locator('#import-pipeline-file').evaluate('node=>node.files.length')==1
    preview=page.locator('#import-pipeline-wave-preview').inner_text()
    assert '1284' in preview and '3 wave(s)' in preview
    assert 'não foram encontrados no discovery atual' not in preview
    assert 'files/not-in-discovery.vcf.gz' not in preview
    page.get_by_role('button',name='Cancelar',exact=True).click()
    open_configuration(page)
    page.get_by_role('button',name='Nova configuração',exact=True).click()
    page.locator('#wave-creation-method').select_option('import-pipeline')
    assert snapshot(page)==initial
    assert page.locator('#import-pipeline-file').evaluate('node=>node.files.length')==0
    assert page.evaluate("importPipelineContent==='' && prioritizedWaveImportContent===''")
    assert page.locator('#import-pipeline-wave-preview').inner_text()==initial_preview
    assert 'DEEP_ARCHIVE: 1284' not in page.locator('#wave-creation-card').inner_text()
    assert 'files/not-in-discovery.vcf.gz' not in page.locator('#wave-creation-card').inner_text()
    assert not page.evaluate("calls.some(call=>['PUT','DELETE'].includes(call.options.method)||(call.options.method==='POST'&&!call.path.endsWith('/preview')))")


def test_cancel_does_not_pretend_to_undo_a_creation_already_sent_to_server(page):
    page.evaluate("window.delayCreate=true;document.querySelector('#wave-name').value='pending-name'")
    page.evaluate("() => {window.creationResult=api('/api/sources/34/waves',{method:'POST',body:JSON.stringify({name:'pending-name',max_bytes:1})});}")
    page.wait_for_function('Boolean(window.finishCreate)')
    assert page.get_by_role('button',name='Cancelar',exact=True).is_disabled()
    assert page.get_by_role('button',name='Nova configuração',exact=True).is_disabled()
    assert page.locator('#wave-creation-method').is_disabled()
    page.evaluate("closeModal('#wave-configurations-modal')")
    assert page.locator('#wave-configurations-modal').is_visible()
    assert page.locator('#wave-name').input_value()=='pending-name'
    assert 'já enviada ao servidor' in page.evaluate('notes[0]')
    page.evaluate('finishCreate()')
    page.wait_for_function("!document.querySelector('#wave-configurations-cancel').disabled")
    page.get_by_role('button',name='Cancelar',exact=True).click()
    assert not page.locator('#wave-configurations-modal').is_visible()
