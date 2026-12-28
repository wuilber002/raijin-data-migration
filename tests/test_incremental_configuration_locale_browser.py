"""Incremental configuration outcomes follow locale changes without replay."""
import os

import pytest

from test_wave_edit_locale_browser import editor
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def incremental(editor):
    page = editor
    page.evaluate("""async () => {
      cancelWaveConfigurationEdit();
      Object.assign(sources[0],{s3_bucket:'private-source',destination_bucket:'private-destination',destination_prefix:'data/'});
      item.mode='incremental';item.status='WAITING_FOR_FILES';item.incremental=null;
      item.parameters.prefix_uri='s3://private-source/approved/';
      RaijinPanelReads.fetchLong=(path,options)=>{
        reads.push({path});return Promise.resolve({source_id:34,items:[item],incremental_enabled:true});
      };
      window.dynamicWaveMaxBytes=()=>Number($('#dynamic-wave-size').value)*1024**4;
      await loadWaveConfigurations();
    }""")
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('action', ['create', 'discover', 'scope'])
@pytest.mark.parametrize('outcome', ['unconfirmed', 'known-error', 'private-error'])
def test_incremental_outcomes_are_live(incremental, initial, target, action, outcome):
    page = incremental
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    if action == 'create':
        page.evaluate("""() => {
          newWaveConfiguration();$('#wave-creation-method').value='dynamic';
          $('#wave-creation-method').dispatchEvent(new Event('change'));
          $('#incremental-enabled').checked=true;
          $('#incremental-enabled').dispatchEvent(new Event('change'));
          $('#incremental-prefix').value='s3://private-source/approved/';
          $('#dynamic-wave-size').value='1';
          $('#dynamic-wave-unit').value='TB';
          void raijinIncrementalSubmit();
        }""")
    else:
        if action == 'scope':
            page.evaluate("""async () => {
              item.status='PREVIEW';item.incremental={job_id:45,state:'PREVIEW',
                historical_objects:1,historical_bytes:42,observed_objects:1,
                observed_bytes:42,admitted_objects:0,admitted_bytes:0,excluded_count:0};
              await loadWaveConfigurations();
            }""")
        page.locator('[data-action="'+('DISCOVER' if action == 'discover' else 'INCLUDE_LISTED')+'"]').click()
    page.wait_for_function('calls.length===1')
    reads_before = page.evaluate('reads.length')
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert page.evaluate('[reads.length,calls.length]') == [reads_before, 1]
    if outcome == 'unconfirmed':
        page.evaluate('calls[0].resolve({})')
    else:
        message = ('Configuration changed; refresh before editing'
                   if outcome == 'known-error' else 'Private technical /Standard/ data')
        page.evaluate('(message)=>calls[0].reject(new Error(message))', message)
    toast = page.locator('#notification-stack .notification-message').last
    toast.wait_for()
    before_switch = toast.inner_text()
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    if outcome == 'unconfirmed':
        key = 'incrementalConfig.unconfirmed' if action == 'create' else 'incrementalConfig.discoveryUnconfirmed'
        assert toast.inner_text() == page.evaluate('(key)=>t(key)', key)
        assert toast.inner_text() != before_switch
    elif outcome == 'known-error':
        assert toast.inner_text() == page.evaluate("(key)=>t(key)", message)
        assert toast.inner_text() != before_switch
    else:
        assert toast.inner_text() == message
    assert page.evaluate('[reads.length,calls.length]') == [reads_before, 1]
    assert page.locator('#notification-stack .notification.error').count() == 1
    if action == 'create':
        assert page.locator('#incremental-prefix').input_value() == 's3://private-source/approved/'
        assert page.locator('#dynamic-wave-size').input_value() == '1'


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('method', ['', '/automatic', '/dynamic', '/import-pipeline'])
def test_queued_receipt_keeps_exact_identity_and_live_copy(editor, initial, target, method):
    page = editor
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.evaluate("""method => {
      cancelWaveConfigurationEdit();
      window.queuedRequest=api('/api/sources/34/waves'+method,
        {method:'POST',body:JSON.stringify({max_bytes:1024**4})});
    }""", method)
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({status:'QUEUED',pipeline_run_id:'9007199254740993'})")
    toast = page.locator('#notification-stack .notification-message').last
    toast.wait_for()
    before = page.evaluate('[reads.length,calls.length]')
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert toast.inner_text() == page.evaluate("t('incrementalConfig.pipelineQueued',{id:'9007199254740993'})")
    assert '9007199254740993' in toast.inner_text()
    assert page.evaluate('[reads.length,calls.length]') == before
    assert page.locator('#notification-stack .notification.error').count() == 0


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_p0_refresh_warning_uses_live_copy(editor, initial, target):
    page = editor
    page.evaluate("""async () => {
      cancelWaveConfigurationEdit();window.raijinConsoleRole='ADMIN';
      item.pipeline_run_id=91;item.express_import={scope:'private-scope'};
      window.confirmLocalizedAction=async copy=>{window.confirmation=copy;return true};
      await loadWaveConfigurations();
    }""")
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.locator('[data-p0-action="revoke"]').click()
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].reject(new Error('Private detail'))")
    toast = page.locator('#notification-stack .notification-message').last
    toast.wait_for()
    before = page.evaluate('[reads.length,calls.length]')
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert toast.inner_text() == page.evaluate("t('expressImport.refresh')")
    assert 'Private detail' not in toast.inner_text()
    assert page.evaluate('[reads.length,calls.length]') == before


@pytest.mark.parametrize('outcome', ['unconfirmed', 'network'])
@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_discovery_retry_keeps_request_identity(incremental, outcome, initial, target):
    page = incremental
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.locator('[data-action="DISCOVER"]').click()
    page.wait_for_function('calls.length===1')
    page.evaluate('calls[0].resolve({})' if outcome == 'unconfirmed'
                  else "calls[0].reject(new TypeError('network'))")
    page.locator('#notification-stack .notification-message').last.wait_for()
    page.evaluate('(locale)=>setLanguage(locale)', target)
    page.locator('[data-action="DISCOVER"]').click()
    page.wait_for_function('calls.length===2')
    payloads = page.evaluate('calls.map(call=>JSON.parse(call.options.body))')
    assert payloads[0]['request_id'] == payloads[1]['request_id']
    assert payloads[0]['revision'] == payloads[1]['revision'] == 3
    before = page.evaluate('reads.length')
    page.evaluate('calls[1].resolve({job_id:45})')
    page.wait_for_function('(before)=>reads.length===before+1', arg=before)
    assert page.evaluate('calls.length') == 2
