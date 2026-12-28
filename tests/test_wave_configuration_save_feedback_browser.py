"""Deferred real modal saves: feedback, no duplicate PUT, honest completion."""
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
        page.clock.install()
        page.evaluate('''() => {
          window.selectedSource=34;window.sources=[{id:34,name:'varstation-static',pipeline_wave_creation_locked:true}];
          window.raijinConsoleRole='OPERATOR';window.calls=[];window.notes=[];
          window.$=selector=>document.querySelector(selector);window.fmt=String;window.bytes=value=>value+' B';
          window.raijinLocale=()=> 'pt-BR';window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};
          window.addSourceCostButton=()=>{};
          window.showWaveCreationMethod=()=>{};
          window.say=(value,error)=>notes.push({value:typeof value==='function'?value():value,error});
          window.ask=async()=>true;
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.item={id:17,source_id:34,mode:'import-pipeline',pipeline_run_id:49,revision:1,
            parameters:{max_bytes:5*1024**4,size_unit:'TB',restore_days:3,restore_tier:'BULK',transfer_strategy:'AS_OBJECTS_AVAILABLE',wave_name:'original'},
            initial_parameters:{},status:'IN_PROGRESS',wave_count:5,can_edit:true,can_delete:false};
          window.api=async(path,options={})=>{
            calls.push({path,options});
            if(options.method==='PUT')return new Promise((resolve,reject)=>{
              window.finishSave=()=>{Object.assign(item.parameters,JSON.parse(options.body));item.revision++;window.hasSaved=true;resolve(item)};
              window.failSave=()=>reject(new Error('Conexão interrompida'));
            });
            if(window.hasSaved){
              if(window.reloadFails)throw new Error('Lista indisponível');
              if(window.delayReload)return new Promise(resolve=>window.finishReload=()=>resolve({items:[item],next_before_id:null}));
            }
            return {items:[item],next_before_id:null};
          };
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/action-menu.js').read_text())
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        page.locator('#source-action-menu > summary').click()
        page.locator('#wave-configure-open').click()
        page.locator('[data-config-edit="17"]').click()
        page.locator('#wave-configuration-days').fill('9')
        yield page
        browser.close()


def start_save(page):
    page.get_by_role('button',name='Salvar configuração',exact=True).click()
    page.wait_for_function("calls.some(call=>call.options.method==='PUT')")


@pytest.mark.parametrize('new_name', ['  Genesys  ', ''])
def test_edit_loads_existing_base_name_and_saves_the_change(page, new_name):
    field = page.get_by_role('textbox', name='Nome base da wave', exact=True)
    assert field.input_value() == 'original'
    assert field.get_attribute('placeholder') == 'Opcional'
    assert field.get_attribute('title') is None
    help_icon = field.locator('xpath=ancestor::label').locator('[data-help]')
    assert 'sem reiniciar o contador' in help_icon.get_attribute('data-help')
    counter = page.locator('#wave-configuration-edit-form .wave-name-counter')
    assert counter.is_disabled() and counter.input_value() == '000'
    field.fill(new_name)
    start_save(page)
    assert page.evaluate("JSON.parse(calls.find(call=>call.options.method==='PUT').options.body).wave_name") == new_name.strip()
    page.evaluate('finishSave()')
    page.wait_for_function('notes.length===1')
    page.locator('[data-config-edit="17"]').click()
    assert field.input_value() == new_name.strip()
    assert counter.is_disabled()


def test_slow_save_shows_immediate_and_extended_feedback_then_distinct_refresh_phase(page,tmp_path):
    page.evaluate('window.delayReload=true')
    start_save(page)
    form=page.locator('#wave-configuration-edit-form')
    status=page.locator('#wave-configuration-save-status')
    assert status.is_visible() and 'Salvando configuração' in status.inner_text()
    assert form.get_attribute('aria-busy')=='true'
    assert page.get_by_role('button',name='Salvando…',exact=True).is_disabled()
    assert all(control.is_disabled() for control in form.locator('input,select,button').all())
    assert page.locator('#wave-configurations-refresh').is_disabled()
    assert page.locator('#wave-configuration-new').is_disabled()
    # The submit handler also rejects a programmatic repeated submit.
    form.evaluate("el=>el.dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}))")
    assert page.evaluate("calls.filter(call=>call.options.method==='PUT').length")==1
    page.clock.fast_forward(12000)
    assert 'Ainda aguardando a confirmação' in status.inner_text()
    assert 'Não reenvie' in status.inner_text()
    assert page.evaluate('notes')==[]
    page.screenshot(path=str(tmp_path/'wave-configuration-saving.png'),full_page=True)
    page.evaluate('finishSave()')
    page.wait_for_function("Boolean(window.finishReload)")
    assert 'salva no servidor' in status.inner_text()
    assert page.get_by_role('button',name='Atualizando lista…',exact=True).is_disabled()
    assert page.locator('#wave-configuration-editor').is_visible()
    page.clock.fast_forward(12000)
    assert 'A lista ainda está sendo atualizada' in status.inner_text()
    page.evaluate('finishReload()')
    page.wait_for_function("document.querySelector('#wave-configuration-editor').classList.contains('hidden')")
    assert form.get_attribute('aria-busy') is None
    assert page.evaluate('notes.length')==1
    assert page.evaluate('notes[0].value').startswith('Configuração salva.')
    assert page.locator('#wave-configurations-refresh').is_enabled()


def test_confirmed_save_with_hanging_refresh_releases_controls_without_retrying_write(page):
    page.evaluate('window.delayReload=true')
    start_save(page)
    page.evaluate('finishSave()')
    page.wait_for_function('Boolean(window.finishReload)')
    page.clock.fast_forward(15000)
    page.wait_for_function("notes.some(note=>note.value.includes('salva no servidor, mas'))")
    assert page.evaluate("calls.filter(call=>call.options.method==='PUT').length") == 1
    assert page.locator('#wave-configurations-refresh').is_enabled()
    assert page.locator('#wave-configuration-edit-form').get_attribute('aria-busy') is None


def test_failed_or_ambiguous_save_preserves_values_and_restores_controls_without_claiming_success(page):
    start_save(page)
    page.evaluate('failSave()')
    page.wait_for_function("document.querySelector('#wave-configuration-save-status').dataset.state==='error'")
    assert page.locator('#wave-configuration-save-status').get_attribute('role')=='alert'
    assert 'Não foi possível confirmar o salvamento' in page.locator('#wave-configuration-save-status').inner_text()
    assert page.locator('#wave-configuration-editor').is_visible()
    assert page.locator('#wave-configuration-days').input_value()=='9'
    assert page.locator('#wave-configuration-days').is_enabled()
    assert page.get_by_role('button',name='Salvar configuração',exact=True).is_enabled()
    assert page.get_by_role('button',name='Cancelar edição',exact=True).is_enabled()
    assert not page.evaluate("notes.some(note=>note.value.startsWith('Configuração salva.'))")
    page.clock.fast_forward(20000)
    assert page.locator('#wave-configuration-save-status').get_attribute('data-state')=='error'


def test_confirmed_write_with_failed_list_reload_is_not_reported_as_failed_save(page):
    page.evaluate('window.reloadFails=true')
    start_save(page)
    page.evaluate('finishSave()')
    page.wait_for_function('notes.length===1')
    assert page.evaluate('notes[0].value').startswith('Configuração salva no servidor, mas')
    assert 'Atualizar lista' in page.evaluate('notes[0].value')
    assert not page.locator('#wave-configuration-editor').is_visible()


def test_source_change_during_pending_save_does_not_publish_old_success_in_new_context(page):
    start_save(page)
    page.evaluate('window.selectedSource=99;syncSourceDependentControls()')
    assert not page.locator('#wave-configurations-modal').is_visible()
    page.evaluate('finishSave()')
    page.wait_for_function("!document.querySelector('#wave-configuration-edit-form').hasAttribute('aria-busy')")
    page.clock.fast_forward(20000)
    assert page.evaluate('notes')==[]


def test_cancel_and_new_configuration_are_guarded_while_request_is_pending(page):
    start_save(page)
    page.evaluate('cancelWaveConfigurationEdit();newWaveConfiguration()')
    assert page.locator('#wave-configuration-editor').is_visible()
    assert not page.locator('#wave-creation-card').is_visible()
    page.evaluate('finishSave()')
    page.wait_for_function('notes.length===1')


@pytest.mark.parametrize('motion', ['no-preference', 'reduce'])
def test_both_save_indicators_keep_visible_animation_while_waiting(page,motion):
    page.emulate_media(reduced_motion=motion)
    start_save(page)
    page.clock.resume()
    states=page.evaluate('''() => [
      ['#wave-configuration-save-status .wave-configuration-save-spinner',null],['.wave-config-save-busy','::before']
    ].map(([selector,pseudo])=>{
      const node=document.querySelector(selector),style=getComputedStyle(node,pseudo);
      return {selector,pseudo,name:style.animationName,state:style.animationPlayState,
        display:style.display,transform:style.transform,opacity:style.opacity};
    })''')
    for state in states:
        assert state['name']==('wave-config-save-pulse' if motion=='reduce' else 'wave-config-save-spin')
        assert state['state']=='running'
        # A non-replaced inline box cannot visibly rotate.
        assert state['display'] not in ('inline','none')
        property_name='opacity' if motion=='reduce' else 'transform'
        page.wait_for_function('''({selector,pseudo,property,previous}) =>
          getComputedStyle(document.querySelector(selector),pseudo)[property]!==previous''',
          arg={**state,'property':property_name,'previous':state[property_name]},timeout=3000)
    assert page.evaluate("calls.filter(call=>call.options.method==='PUT').length")==1
    page.evaluate('failSave()')
    page.wait_for_function("document.querySelector('#wave-configuration-save-status').dataset.state==='error'")
    assert not page.locator('#wave-configuration-save-status .wave-configuration-save-spinner').is_visible()
    assert page.evaluate("getComputedStyle(document.querySelector('#wave-configuration-edit-form button[type=submit]'),'::before').content") in ('none','normal')
