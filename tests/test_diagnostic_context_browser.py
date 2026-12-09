"""Real browser storage: capped gate history, cross-tab emergency upload, no input."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_restore_statistics_browser import browser
from test_diagnostics_browser import emergency

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def test_context_is_capped_allowlisted_deduplicated_and_expires(browser):
    context=browser.new_context()
    def route(route):
        if urlsplit(route.request.url).path.endswith('.js'):
            route.fulfill(body=Path('app/static/diagnostic-context.js').read_text(),content_type='text/javascript')
        else:
            route.fulfill(body='<script src="/static/diagnostic-context.js?v='+('a'*40)+'"></script>')
    context.route('**/*',route)
    page=context.new_page();page.goto('http://console.test/')
    page.evaluate('''() => {
      const row={source_id:34,reason:'READY',blocked:false,method:'import-pipeline',storage_class:'DEEP_ARCHIVE',
        file_content:'private patient list',par_url:'private PAR',file_name:'private.txt'};
      for(let i=0;i<50;i++)raijinDiagnosticContext.capture({...row,blocked:!!(i%2),reason:i%2?'PREVIEW_PENDING':'READY'});
      raijinDiagnosticContext.capture({...row,blocked:true,reason:'PREVIEW_PENDING'});
    }''')
    samples=page.evaluate('raijinDiagnosticContext.snapshot()')
    assert len(samples)==40 and 'private' not in json.dumps(samples)
    assert samples[-1]['reason']=='PREVIEW_PENDING' and samples[-1]['build_revision']=='a'*40
    other=context.new_page();other.goto('http://console.test/diagnostics')
    assert other.evaluate('raijinDiagnosticContext.snapshot()')==samples
    other.evaluate('''() => {
      const samples=raijinDiagnosticContext.snapshot();
      localStorage.setItem('raijin-diagnostic-gates-v1',JSON.stringify([
        {...samples[0],at:'2000-01-01T00:00:00Z'}, {...samples[0],at:'2100-01-01T00:00:00Z'},
        {...samples[0],reason:'private'}, {...samples[0],par_url:'private'}]));
    }''')
    samples=other.evaluate('raijinDiagnosticContext.snapshot()')
    assert len(samples)==1 and 'private' not in json.dumps(samples)
    page.evaluate("localStorage.setItem('raijin-diagnostic-gates-v1','corrupt')")
    assert page.evaluate('raijinDiagnosticContext.snapshot()')==[]
    context.close()


def test_storage_unavailable_does_not_break_the_page_or_capture(browser):
    page=browser.new_page()
    page.route('**/*',lambda route:route.fulfill(body='<html></html>'))
    page.goto('http://console.test/')
    page.evaluate("Object.defineProperty(window,'localStorage',{get(){throw new Error('disabled')}})")
    # currentScript is non-null when executed as an actual script element.
    page.add_script_tag(content=Path('app/static/diagnostic-context.js').read_text().replace(
        'new URL(document.currentScript.src)',"new URL('http://console.test/static/diagnostic-context.js')"))
    assert page.evaluate('raijinDiagnosticContext.snapshot()')==[]
    page.evaluate("raijinDiagnosticContext.capture({source_id:34,reason:'READY',blocked:false,method:'manual',storage_class:''})")
    page.close()


def test_emergency_upload_includes_only_projected_gate_context(browser):
    page,calls,_=emergency(browser)
    page.evaluate("raijinDiagnosticContext.capture({source_id:34,reason:'READY',blocked:false,method:'import-pipeline',storage_class:'',file_content:'private'})")
    page.locator('#generate').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('Bundle enviado:')")
    upload=next(call for call in calls if call['path']=='/api/admin/diagnostic-bundle' and call['method']=='POST')
    assert upload['body']['client_context'][0]['source_id']==34
    assert 'private' not in json.dumps(upload['body'])
    page.close()
