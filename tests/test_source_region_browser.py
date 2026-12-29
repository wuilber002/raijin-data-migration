"""The edit form must show the stored region, never a convenient default."""
import os
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_region_is_read_only_and_missing_profile_is_not_misrepresented():
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    function = page_source[page_source.index('function applyAwsConnectionRegion('):
                           page_source.index('async function loadAwsConnections(')]
    lock_function = next(line for line in page_source.splitlines() if line.startswith('function setSourceEditConfigurationLocked('))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="aws-connection"><option value="2" selected>connection</option></select><input id="region">')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate("window.$=s=>document.querySelector(s);window.awsConnections=[{id:2,regions:[{id:5,active:true,aws_region:'us-east-1',control_bucket:'control'}]}]")
        page.add_script_tag(content=function)
        page.evaluate("applyAwsConnectionRegion({aws_region:'sa-east-1',aws_connection_region_id:null})")
        assert page.locator('#region').input_value() == 'sa-east-1'
        assert page.locator('#region').get_attribute('type') == 'hidden'
        assert 'Não determinada' in page.locator('#source-region-info').inner_text()
        assert page.locator('.raijin-status-led[data-state="error"]').count() == 1
        assert 'não liberada' in page.locator('.raijin-status-led').get_attribute('aria-label')
        page.evaluate("applyAwsConnectionRegion({aws_region:'us-east-1',aws_bucket_region:'us-east-1',aws_connection_region_id:5,aws_region_alignment:{ready:true}})")
        assert page.locator('.raijin-status-led[data-state="success"]').count() == 1
        assert 'correspondente' in page.locator('.raijin-status-led').get_attribute('aria-label')
        assert page.locator('#region').input_value() == 'us-east-1'
        page.add_script_tag(content=lock_function)
        page.evaluate('setSourceEditConfigurationLocked(true)')
        assert page.locator('#aws-connection-region').count() == 0
        browser.close()


def test_revalidation_keeps_blocked_on_failure_and_updates_led_on_success():
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    function = page_source[page_source.index('function applyAwsConnectionRegion('):
                           page_source.index('async function loadAwsConnections(')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<label><input id="region"></label>')
        page.add_style_tag(content=Path('app/static/status-led.css').read_text())
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.editingSource=7;window.fail=true;
          window.sources=[{id:7,aws_region:'us-east-1',aws_bucket_region:'us-east-1',
            aws_region_alignment:{status:'MISSING_REGION_PROFILE',ready:false}}];
          window.api=async()=>{if(fail)throw Error('Perfil ainda não cadastrado');return {status:'ALIGNED'}};
          window.loadSources=async()=>{sources[0].aws_region_alignment={status:'ALIGNED',ready:true}};
          window.messages=[];window.say=(message)=>messages.push(message);
        }''')
        page.add_script_tag(content=function)
        page.evaluate('applyAwsConnectionRegion(sources[0])')
        button=page.locator('#source-region-info button')
        assert 'Revalidar' in button.aria_snapshot()
        assert page.locator('.raijin-status-led[data-state="error"]').count() == 1
        page.evaluate("() => {window.api=()=>new Promise((_resolve,reject)=>window.rejectProbe=reject)}")
        button.click()
        assert button.is_disabled() and button.inner_text() == 'Validando…'
        assert button.get_attribute('aria-busy') == 'true'
        page.evaluate("rejectProbe(Error('Perfil ainda não cadastrado'))")
        button.wait_for(state='visible')
        page.wait_for_function("document.querySelector('#source-region-info button')?.disabled===false")
        assert button.get_attribute('aria-busy') is None
        page.evaluate("() => {window.api=async()=>{if(fail)throw Error('Perfil ainda não cadastrado');return {status:'ALIGNED'}}}")
        button.click()
        assert page.evaluate('messages.at(-1)').endswith('Perfil ainda não cadastrado')
        assert button.is_enabled()
        assert page.locator('.raijin-status-led[data-state="error"]').count() == 1
        page.evaluate('fail=false')
        button.click()
        page.locator('.raijin-status-led[data-state="success"]').wait_for()
        assert page.locator('#source-region-info button').count() == 0
        assert 'nenhuma operação foi iniciada' in page.evaluate('messages.at(-1)').lower()
        assert 'acesso pela rota regional não foi confirmado' in page.evaluate('messages.at(-1)')
        browser.close()


def test_revalidation_is_deduplicated_and_ignores_response_after_source_change():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    layout=html[html.index('window.raijinSourceEditorLayout=function(edit)'):
                html.index('function applyAwsConnectionRegion(')]
    region=html[html.index('function applyAwsConnectionRegion('):html.index('async function loadAwsConnections(')]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="source-modal"><div class="modal-header"><h2>Editar</h2><button class="modal-close">Fechar</button></div>
          <form id="source-form"><div class="source-form-actions"><button id="source-submit">Salvar</button></div>
          <label><span>Região AWS</span><input id="region"></label><input id="bucket" value="first">
          <select id="aws-connection"><option value="2" selected>connection</option></select></form></div>''')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.editingSource=7;window.selectedSource=7;
          window.sources=[{id:7,aws_region:'us-east-1',s3_bucket:'first',aws_connection_id:2,
            aws_region_alignment:{ready:false,status:'BUCKET_REGION_UNKNOWN'}},
            {id:8,aws_region:'sa-east-1',s3_bucket:'second',aws_connection_id:2,
            aws_region_alignment:{ready:false,status:'BUCKET_REGION_UNKNOWN'}}];
          window.calls=0;window.messages=[];window.reloads=0;
          window.api=()=>{calls++;return new Promise(resolve=>window.finishValidation=resolve)};
          window.loadSources=async()=>{reloads++};window.say=value=>messages.push(value);
        }''')
        page.add_script_tag(content=layout+region)
        page.evaluate('raijinSourceEditorLayout(true);applyAwsConnectionRegion(sources[0])')
        page.locator('#source-region-header-revalidate').click()
        page.evaluate('applyAwsConnectionRegion(sources[0])')
        assert page.locator('#source-region-header-revalidate').is_disabled()
        assert page.locator('#source-region-header-revalidate').inner_text()=='Validando…'
        assert page.locator('#source-region-header-revalidate').get_attribute('aria-busy')=='true'
        page.evaluate("document.querySelector('#source-region-header-revalidate').click()")
        assert page.evaluate('calls')==1
        page.evaluate('''()=>{raijinSourceEditorLayout(true);editingSource=8;selectedSource=8;
          document.querySelector('#bucket').value='second';applyAwsConnectionRegion(sources[1]);
          finishValidation({status:'ALIGNED',aws_bucket_region:'us-east-1'});}''')
        page.wait_for_function('!raijinSourceRegionPending.has("7")')
        assert page.locator('#region').input_value()=='sa-east-1'
        assert page.locator('#source-region-header-revalidate').get_attribute('data-source-id')=='8'
        assert page.evaluate('reloads')==0 and page.evaluate('messages')==[]
        page.locator('#source-region-header-revalidate').click()
        page.evaluate('''()=>{raijinSourceEditorLayout(true);applyAwsConnectionRegion(sources[1]);
          finishValidation({status:'ALIGNED',aws_bucket_region:'sa-east-1'});}''')
        page.wait_for_function('!raijinSourceRegionPending.has("8")')
        assert page.locator('#source-region-header-revalidate').is_enabled()
        assert page.locator('#source-region-header-revalidate').inner_text()=='Revalidar região'
        assert page.locator('#source-region-header-revalidate').get_attribute('aria-busy') is None
        assert page.evaluate('reloads')==0 and page.evaluate('messages')==[]
        # A response for the previously entered bucket must not overwrite an
        # unsaved route or trigger a background catalog reload.
        page.locator('#source-region-header-revalidate').click()
        page.evaluate('''()=>{document.querySelector('#bucket').value='changed';
          applyAwsConnectionRegion(sources[1]);
          finishValidation({status:'ALIGNED',aws_bucket_region:'sa-east-1'});}''')
        page.wait_for_function('!raijinSourceRegionPending.has("8")')
        assert 'rota ainda não validada' in page.locator('#source-region-info').inner_text()
        assert page.locator('#source-region-header-revalidate').count()==0
        assert page.evaluate('reloads')==0 and page.evaluate('messages')==[]
        browser.close()


def test_new_source_modal_clears_previous_source_region_status():
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    region_function = page_source[page_source.index('function applyAwsConnectionRegion('):
                                  page_source.index('async function loadAwsConnections(')]
    open_function = page_source[page_source.index('async function openNewSourceModal()'):
                                page_source.index('function closeAwsConnectionConfigurationModal()')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<form id="source-form"><label><input id="region"></label></form>')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {
          const nodes={}; window.$=s=>document.querySelector(s) || (['#source-region-info','#aws-connection-region'].includes(s) ? null : (nodes[s] ||= {
            classList:{add(){},remove(){},contains(){return false}},closest(){return this},value:'',checked:false,disabled:false}));
          window.sourceEditorLoad=null;window.sourceProjectReadController=null;window.raijinConsoleRole='OPERATOR';window.editingSource=7;window.sources=[{id:7,aws_region:'us-east-1',aws_bucket_region:'us-east-1',
            aws_region_alignment:{ready:true,status:'ALIGNED'}}];
          window.selectedSourceCreationProject=()=>({id:1,name:'Projeto'});
          window.loadOciBuckets=async()=>{};window.loadAwsConnections=async()=>{};
          window.setSourceEditConfigurationLocked=()=>{};window.setSourcePrefixes=()=>{};
          window.syncSourceIdentityCopy=()=>{};window.renderAwsConnectionOptions=()=>{};window.openModal=()=>{};
        }''')
        page.add_script_tag(content=region_function + '\n' + open_function)
        page.evaluate('applyAwsConnectionRegion(sources[0])')
        assert page.locator('.raijin-status-led[data-state="success"]').count() == 1
        page.evaluate('openNewSourceModal()')
        info = page.locator('#source-region-info')
        assert 'Detectada automaticamente' in info.inner_text()
        assert info.locator('.raijin-status-led, button').count() == 0
        assert page.locator('#region').input_value() == ''
        browser.close()


def test_unsaved_connection_change_does_not_show_previous_green_status():
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    function = page_source[page_source.index('function applyAwsConnectionRegion('):
                           page_source.index('async function loadAwsConnections(')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<select id="aws-connection"><option value="2">Original</option>
          <option value="3">Outra</option></select><input id="bucket" value="original" oninput="applyAwsConnectionRegion()">
          <label><input id="region"></label>''')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {window.$=s=>document.querySelector(s);window.editingSource=7;
          window.sources=[{id:7,aws_connection_id:2,s3_bucket:'original',aws_region:'us-east-1',aws_bucket_region:'us-east-1',
            aws_region_alignment:{ready:true,status:'ALIGNED'}}]}''')
        page.add_script_tag(content=function)
        page.evaluate('applyAwsConnectionRegion()')
        assert page.locator('.raijin-status-led[data-state="success"]').count() == 1
        page.locator('#aws-connection').select_option('3')
        page.evaluate('applyAwsConnectionRegion()')
        info = page.locator('#source-region-info')
        assert info.locator('.raijin-status-led[data-state="error"]').count() == 1
        assert 'rota ainda não validada' in info.inner_text()
        assert info.locator('button').count() == 0
        page.locator('#aws-connection').select_option('2')
        page.evaluate('applyAwsConnectionRegion()')
        assert info.locator('.raijin-status-led[data-state="success"]').count() == 1
        page.locator('#bucket').fill('outro-bucket')
        assert info.locator('.raijin-status-led[data-state="error"]').count() == 1
        assert 'Não determinada' in info.inner_text() and 'us-east-1' not in info.inner_text()
        assert 'rota ainda não validada' in info.inner_text() and info.locator('button').count() == 0
        page.locator('#bucket').fill('original')
        assert info.locator('.raijin-status-led[data-state="success"]').count() == 1
        browser.close()


@pytest.mark.parametrize(('source', 'expected_region', 'expected_hint'), [
    ({'aws_region': '', 'aws_bucket_region': None, 'aws_region_detection_failed': True,
      'aws_region_alignment': {'status': 'BUCKET_REGION_UNKNOWN', 'ready': False}},
     'Não determinada', 'Falha ao determinar a região do bucket'),
    ({'aws_region': 'sa-east-1', 'aws_bucket_region': 'sa-east-1',
      'aws_region_alignment': {'status': 'MISSING_REGION_PROFILE', 'ready': False}},
     'sa-east-1', 'Região não cadastrada na conexão AWS'),
    ({'aws_region': 'us-east-1', 'aws_bucket_region': 'us-east-1',
      'aws_region_access_validation_failed': True,
      'aws_region_alignment': {'status': 'MISSING_REGION_PROFILE', 'ready': False}},
     'us-east-1', 'Falha ao validar acesso ou rota do bucket'),
    ({'aws_region': 'us-east-1', 'aws_bucket_region': 'us-east-1',
      'aws_region_alignment': {'status': 'MISSING_CONTROL_BUCKET', 'ready': False}},
     'us-east-1', 'Bucket de controle do perfil regional ausente ou inválido'),
])
def test_region_failure_status_is_accessible_in_browser(source, expected_region, expected_hint):
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    function = page_source[page_source.index('function applyAwsConnectionRegion('):
                           page_source.index('async function loadAwsConnections(')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<label><input id="region"></label>')
        page.add_style_tag(content=Path('app/static/status-led.css').read_text())
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('window.$=s=>document.querySelector(s)')
        page.add_script_tag(content=function)
        page.evaluate('(source) => applyAwsConnectionRegion(source)', {'id': 7, **source})
        info = page.locator('#source-region-info')
        assert expected_region in info.inner_text()
        led = info.locator('.raijin-status-led[data-state="error"]')
        assert expected_hint in led.get_attribute('aria-label')
        assert info.get_by_role('button', name='Revalidar região da source', exact=True).is_visible()
        browser.close()


def test_permissions_report_keeps_regions_and_shared_leds_independent():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text()
    lines = source.splitlines()
    base = next(line for line in lines if line.strip().startswith('function openAwsPermissionReport(report)'))
    controls = source[source.index('    const restoreCertificationDefaults='):
                      source.index('    const openAwsPermissionReportWithConnectionControls=')]
    leds = next(line for line in lines if line.strip().startswith('const openAwsPermissionReportWithLeds='))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div id="project-aws-permissions-modal"><div id="project-aws-permissions-content"></div>
          <button id="project-aws-permissions-download"></button></div>''')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.escape=v=>String(v);window.fmt=v=>String(v);
          window.openModal=()=>{};window.awsPermissionCheckMarkup=()=>'<tr><td>Capacidade</td><td>P</td><td>R</td><td>M</td><td>S</td><td>E</td></tr>';
        }''')
        page.add_script_tag(content=base+'\n'+controls+'\n'+leds)
        page.evaluate('''openAwsPermissionReport({connections:[
          {connection_label:'Varstation',region:'us-east-1',checks:[{status:'PASSED'}],restore_test:{eligible:true,source_id:11}},
          {connection_label:'Varstation',region:'sa-east-1',checks:[{status:'FAILED'}],restore_test:{eligible:true,source_id:22}}
        ],sources:[],counts:{}})''')
        headings=page.locator('h3[data-permission-connection-index]')
        assert headings.count() == 2
        assert 'us-east-1' in headings.nth(0).inner_text() and 'sa-east-1' in headings.nth(1).inner_text()
        assert headings.nth(0).locator('button').get_attribute('data-source-id') == '11'
        assert headings.nth(1).locator('button').get_attribute('data-source-id') == '22'
        indicators=page.locator('.permission-led.raijin-status-led')
        assert indicators.count() == 2
        assert indicators.nth(0).get_attribute('aria-label') == 'PASSED'
        assert indicators.nth(1).get_attribute('aria-label') == 'FAILED'
        browser.close()


def test_tiering_probe_discloses_connection_wide_scope_for_each_region():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text()
    start = source.index('    const openAwsPermissionReportWithIntelligentTieringProbe=')
    end = source.index("    document.addEventListener('click',async event=>", start)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-aws-permissions-content"></div>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s); window.escape=v=>String(v); window.fmt=v=>String(v);
          window.raijinLocale=()=> 'pt-BR';
          window.openAwsPermissionReport=()=>{document.querySelector('#project-aws-permissions-content').innerHTML=
            '<h3 data-permission-connection-index="0">us-east-1</h3><div><p></p></div>'+
            '<h3 data-permission-connection-index="1">sa-east-1</h3><div><p></p></div>'};
        }''')
        page.add_script_tag(content=source[start:end])
        page.evaluate('''openAwsPermissionReport({connections:[
          {connection_id:1,intelligent_tiering_archive_probe:{available:true,objects_remaining:2}},
          {connection_id:1,intelligent_tiering_archive_probe:{available:true,objects_remaining:2}}
        ]})''')
        assert page.get_by_text('Pesquisa compartilhada entre as regiões desta conexão:', exact=False).count() == 2
        assert page.locator('[data-intelligent-tiering-archive-probe]').count() == 2
        browser.close()
