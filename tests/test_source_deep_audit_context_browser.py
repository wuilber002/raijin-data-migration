"""Source audit previews must authorize only the original selection."""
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
        page.set_content('<div></div>')
        page.evaluate('''()=>{
          window.selectedSource='10';window.raijinSelectedProjectId='2';window.calls=[];window.messages=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
          window.RaijinPanelReads={fetchLong:(path,options)=>api(path,options)};
          window.ask=()=>new Promise(resolve=>window.confirmAudit=resolve);
          window.say=message=>messages.push(message);window.fmt=String;window.bytes=String;window.duration=String;
          for(const name of ['loadWaves','loadTasks','loadHealth','loadEvents'])window[name]=async()=>{};
        }''')
        shell = Path('app/static/index.html').read_text()
        page.add_script_tag(content=shell[shell.index('function auditMinimumTime('):shell.index('function addSourceDeepAuditButton(')])
        yield page
        browser.close()


def preview(page):
    page.evaluate('''()=>calls[0].resolve({source_id:10,waves:2,objects:5,bytes:100,throughput_mbps:0})''')
    page.wait_for_function('typeof confirmAudit === "function"')


def test_confirmed_preview_targets_original_source_once(page):
    page.evaluate('''()=>{window.run=startSourceDeepAudit();startSourceDeepAudit()}''')
    assert page.evaluate('calls.length') == 1
    preview(page)
    page.evaluate('confirmAudit(true)')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[1].path') == '/api/sources/10/deep-audit'
    assert page.evaluate('calls[1].options.method') == 'POST'
    page.evaluate('calls[1].resolve({waves:2})')
    page.evaluate('run')
    assert page.evaluate('calls.length') == 2


def test_source_change_before_preview_prevents_confirmation(page):
    page.evaluate('''()=>{window.run=startSourceDeepAudit();selectedSource='11';
      document.dispatchEvent(new Event('raijin:source-changed'));
      calls[0].resolve({source_id:10,waves:2,objects:5,bytes:100,throughput_mbps:0})}''')
    page.evaluate('run')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].options.signal.aborted') is True
    assert page.evaluate('typeof confirmAudit') == 'undefined'


def test_context_change_cancels_real_coordinated_preview_even_if_transport_hangs(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{window.run=startSourceDeepAudit()}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{selectedSource='11';document.dispatchEvent(new Event('raijin:source-changed'))}''')
    page.evaluate('run')
    assert page.evaluate('calls[0].options.signal.aborted') is True
    page.evaluate('''()=>{window.next=startSourceDeepAudit()}''')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[1].path') == '/api/sources/11/deep-audit-preview'
    page.evaluate('''()=>calls[1].resolve({source_id:11,waves:0})''')
    page.evaluate('next')


def test_preview_for_different_source_cannot_be_confirmed(page):
    page.evaluate('''()=>{window.run=startSourceDeepAudit();
      calls[0].resolve({source_id:11,waves:2,objects:5,bytes:100,throughput_mbps:0})}''')
    page.evaluate('run')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('typeof confirmAudit') == 'undefined'
    assert 'não corresponde' in page.evaluate('messages[0]')


@pytest.mark.parametrize('event', ['raijin:source-changed', 'raijin:project-changed'])
def test_context_switch_and_return_during_confirmation_cannot_submit(page, event):
    page.evaluate('''()=>{window.run=startSourceDeepAudit()}''')
    preview(page)
    page.evaluate('''event=>{document.dispatchEvent(new Event(event));document.dispatchEvent(new Event(event));confirmAudit(true)}''', event)
    page.evaluate('run')
    assert page.evaluate('calls.length') == 1
