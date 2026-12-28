"""Configuration edits keep localized feedback live without replaying writes."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def editor(shell):
    page = shell
    html = Path('app/static/index.html').read_text()
    page.evaluate("""() => {
      window.$=selector=>document.querySelector(selector);
      window.selectedSource=34;window.sources=[{id:34,name:'Standard'}];
      window.raijinConsoleRole='OPERATOR';window.fmt=String;window.bytes=value=>value+' B';
      window.syncSourceDependentControls=()=>{};window.showWaveCreationMethod=()=>{};
      window.ask=async()=>true;window.say=()=>{};window.loadSummary=async()=>{};
      window.addSourceCostButton=()=>{};
      window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.calls=[];window.reads=[];
      window.item={id:17,source_id:34,mode:'dynamic',revision:3,status:'QUEUED',
        wave_count:0,can_edit:true,can_delete:false,data_totals:{objects:1,size_bytes:42},
        parameters:{wave_name:'Standard',description:'Copy all',max_bytes:1024**4,
          size_unit:'TB',restore_days:3,restore_tier:'BULK',
          transfer_strategy:'AS_OBJECTS_AVAILABLE'}};
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.RaijinPanelReads={fetchLong:(path,options)=>{
        reads.push({path});return Promise.resolve({source_id:34,items:[item],next_before_id:null});
      }};
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-migrations').classList.add('active');
    }""")
    start = html.index('function dismissNotification(')
    page.add_script_tag(content=html[start:html.index('function sayProjectMoveComplete(', start)])
    page.add_script_tag(path='app/static/action-menu.js')
    page.add_script_tag(path='app/static/wave-configurations.js')
    page.evaluate('openWaveConfigurations()')
    page.locator('[data-config-edit="17"]').click()
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('outcome', [
    'pending', 'slow', 'failed', 'invalid-name', 'saved',
    'refresh-pending', 'refresh-slow', 'refresh-failed',
])
def test_edit_feedback_preserves_draft_and_single_request(editor, initial, target, outcome):
    page = editor
    page.evaluate('(language)=>setLanguage(language)', initial)
    page.locator('#wave-configuration-base-name').fill('my-unchanged-draft')
    page.locator('#wave-configuration-description').fill('Standard')
    page.clock.install()
    page.locator('#wave-configuration-edit-form [type=submit]').click()
    page.wait_for_function('calls.length===1')
    if outcome.startswith('refresh-'):
        page.evaluate("""() => {
          RaijinPanelReads.fetchLong=(path,options)=>new Promise((resolve,reject)=>{
            reads.push({path});window.finishRefresh={resolve,reject};
          });
          calls[0].resolve({});
        }""")
        page.wait_for_function('Boolean(window.finishRefresh)')
        if outcome == 'refresh-failed':
            page.evaluate("finishRefresh.reject(new Error('technical detail'))")
            page.locator('#wave-configuration-editor').wait_for(state='hidden')
    elif outcome == 'failed':
        page.evaluate("calls[0].reject(new Error('SOURCE_CONFIGURATION_BUSY'))")
        page.wait_for_function("document.querySelector('#wave-configuration-save-status').dataset.state==='error'")
    elif outcome == 'invalid-name':
        page.evaluate("calls[0].reject(Object.assign(new Error('invalid'),{invalidFields:['wave_name']}))")
        page.wait_for_function("document.activeElement.id==='wave-configuration-base-name'")
    elif outcome == 'saved':
        page.evaluate('calls[0].resolve({})')
        page.locator('#wave-configuration-editor').wait_for(state='hidden')
    if outcome in ('slow', 'refresh-slow'):
        page.clock.fast_forward(10001)
    before_reads = page.evaluate('reads.length')
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('reads.length') == before_reads
    assert page.locator('#wave-configuration-base-name').input_value() == 'my-unchanged-draft'
    assert page.locator('#wave-configuration-description').input_value() == 'Standard'
    if outcome == 'failed':
        expected = 'Could not confirm the save:' if target == 'en' else 'Não foi possível confirmar o salvamento:'
        assert expected in page.inner_text('#wave-configuration-save-message')
        assert expected in page.locator('#notification-stack .notification-message').last.inner_text()
        assert 'SOURCE_CONFIGURATION_BUSY' in page.inner_text('#wave-configuration-save-message')
        assert page.locator('#notification-stack .notification.error').count() == 1
    elif outcome == 'invalid-name':
        expected = '64 characters' if target == 'en' else '64 caracteres'
        assert expected in page.inner_text('#wave-configuration-save-message')
        assert page.locator('#wave-configuration-base-name').evaluate('(node)=>node===document.activeElement')
    elif outcome in ('pending', 'slow', 'refresh-pending', 'refresh-slow'):
        expected = {
            'pending': ('Saving configuration', 'Salvando configuração'),
            'slow': ('Still waiting for confirmation', 'Ainda aguardando a confirmação'),
            'refresh-pending': ('Refreshing the configuration list', 'Atualizando a lista de configurações'),
            'refresh-slow': ('Wait for the list to finish refreshing', 'A lista ainda está sendo atualizada'),
        }[outcome][0 if target == 'en' else 1]
        assert expected in page.inner_text('#wave-configuration-save-message')
        assert page.locator('#wave-configuration-edit-form').get_attribute('aria-busy') == 'true'
        assert page.locator('#wave-configuration-base-name').is_disabled()
        page.evaluate('finishRefresh.resolve({items:[item]})' if outcome.startswith('refresh-') else 'calls[0].resolve({})')
    elif outcome == 'refresh-failed':
        expected = 'list could not be refreshed' if target == 'en' else 'não foi possível atualizar a lista'
        assert expected in page.locator('#notification-stack .notification-message').last.inner_text()
    else:
        expected = 'Configuration saved.' if target == 'en' else 'Configuração salva.'
        assert expected in page.locator('#notification-stack .notification-message').last.inner_text()
    payload = page.evaluate('JSON.parse(calls[0].options.body)')
    assert payload['wave_name'] == 'my-unchanged-draft'
    assert payload['description'] == 'Standard'
