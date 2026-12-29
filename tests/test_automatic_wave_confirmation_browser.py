"""Confirmation must only submit the source and parameters that were previewed."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<input id="wave-creation-method" value="automatic"><input id="automatic-wave-size" value="10"><input id="automatic-wave-unit" value="GB">
          <input id="automatic-restore-days" value="7"><input id="automatic-restore-tier" value="STANDARD">
          <input id="automatic-transfer-release-policy" value="AUTO">
          <input id="prefix-wave-size" value="10"><input id="prefix-wave-unit" value="GB">
          <input id="prefix-restore-days" value="7"><input id="prefix-restore-tier" value="STANDARD">
          <input id="prefix-transfer-release-policy" value="AUTO"><input id="prefix-wave-prefix" value="folder/">''')
        page.evaluate('''()=>{
          window.selectedSource='10';window.raijinSelectedProjectId='2';window.calls=[];window.messages=[];
          window.$=selector=>document.querySelector(selector);window.submitAutomaticWaveForm=()=>{};
          window.waveBytes=(size,unit)=>Number($(size).value)*1000;window.storageClassValue=()=>'';
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
          window.ask=()=>new Promise(resolve=>window.confirmWave=resolve);
          window.say=message=>messages.push(typeof message==='function'?message():message);window.fmt=String;window.bytes=String;
          for(const name of ['loadSummary','loadInventory','loadWaves','loadTasks','loadHealth','loadEvents',
            'previewPrefixWaves','previewAutomaticWaves'])window[name]=async()=>{};
        }''')
        catalog=json.loads(Path('app/static/locales/pt-BR.json').read_text())
        page.evaluate(r"""catalog=>{
          window.t=(key,values={})=>catalog[key].replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",catalog)
        shell = Path('app/static/index.html').read_text()
        start = shell.index('let automaticWaveContextRevision=')
        end = shell.index("$('#wave-form').addEventListener", start)
        page.add_script_tag(content=shell[start:end])
        yield page
        browser.close()


def preview(page):
    page.evaluate('''()=>calls[0].resolve({objects:5,bytes:100,estimated_waves:2,max_automatic_waves:10000})''')
    page.wait_for_function('typeof confirmWave === "function" || messages.length')
    assert page.evaluate('typeof confirmWave === "function"'), page.evaluate('messages')


@pytest.mark.parametrize('prefix', [False, True])
def test_confirmation_submits_previewed_source_and_parameters_once(page, prefix):
    page.evaluate('''prefix=>{window.run=submitAutomaticWaveForm(prefix);submitAutomaticWaveForm(prefix)}''', prefix)
    assert page.evaluate('calls.length') == 1
    preview(page)
    page.evaluate('confirmWave(true)')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[1].path') == '/api/sources/10/waves/automatic'
    payload = page.evaluate('JSON.parse(calls[1].options.body)')
    assert payload['prefix'] == ('folder/' if prefix else '')
    assert payload['max_bytes'] == 10000 and payload['restore_days'] == 7
    page.evaluate('calls[1].resolve({waves:2,objects:5,bytes:100})')
    page.evaluate('run')
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('event', ['raijin:source-changed', 'raijin:project-changed'])
def test_switching_context_and_returning_during_confirmation_does_not_submit(page, event):
    page.evaluate('''()=>{window.run=submitAutomaticWaveForm(false)}''')
    preview(page)
    page.evaluate('''event=>{document.dispatchEvent(new Event(event));document.dispatchEvent(new Event(event));confirmWave(true)}''', event)
    page.evaluate('run')
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('selector,value', [('#automatic-restore-days','30'),
                                            ('#automatic-wave-unit','MB'),
                                            ('#wave-creation-method','prefix')])
def test_changed_parameters_during_confirmation_do_not_submit(page, selector, value):
    page.evaluate('''()=>{window.run=submitAutomaticWaveForm(false)}''')
    preview(page)
    page.evaluate('''([selector,value])=>{document.querySelector(selector).value=value;confirmWave(true)}''', [selector, value])
    page.evaluate('run')
    assert page.evaluate('calls.length') == 1
    assert 'formulário mudou' in page.evaluate('messages[0]')


def test_source_change_during_preview_never_opens_confirmation(page):
    page.evaluate('''()=>{window.run=submitAutomaticWaveForm(false);selectedSource='11';
      document.dispatchEvent(new Event('raijin:source-changed'));
      calls[0].resolve({objects:5,bytes:100,estimated_waves:2,max_automatic_waves:10000})}''')
    page.evaluate('run')
    assert page.evaluate('typeof confirmWave') == 'undefined'
    assert page.evaluate('calls.length') == 1
