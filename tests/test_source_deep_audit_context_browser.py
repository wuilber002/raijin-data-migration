"""Source audit previews must authorize only the original selection."""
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
        page.set_content('<div></div>')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        page.evaluate(r"""catalogs => {
          window.locale='pt-BR';
          window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",catalogs)
        page.evaluate('''()=>{
          window.selectedSource='10';window.raijinSelectedProjectId='2';window.calls=[];window.messages=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
          window.RaijinPanelReads={fetchLong:(path,options)=>api(path,options)};
          window.ask=()=>new Promise(resolve=>window.confirmAudit=resolve);
          window.say=message=>messages.push(message);window.fmt=String;window.bytes=String;window.duration=String;
          for(const name of ['loadWaves','loadTasks','loadHealth','loadEvents'])window[name]=async()=>{};
        }''')
        shell = Path('app/static/index.html').read_text()
        page.add_script_tag(content=shell[shell.index('async function confirmLocalizedAction('):
                                          shell.index('\n}',shell.index('async function confirmLocalizedAction('))+2])
        page.add_script_tag(content=shell[shell.index('function auditMinimumTime('):shell.index("document.addEventListener('raijin:language-changed',renameDeepAuditButtons")])
        yield page
        browser.close()


@pytest.fixture
def actions(page):
    shell=Path('app/static/index.html').read_text()
    page.set_content(next(line for line in shell.splitlines() if 'id="audit-modal"' in line)+'<div id="pipeline-history"></div>')
    page.evaluate("window.$=s=>document.querySelector(s)")
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith("document.addEventListener('keydown'") and 'closeAuditModal()' in line))
    page.add_script_tag(content="let auditWaveId=null,auditReachedEnd=false;"+shell[shell.index('let auditPreview='):shell.index('function renderDeepAudits(')])
    page.add_script_tag(content=shell[shell.index('let recoveryPreview='):shell.index('async function releasePipelineRestoreValidation(')])
    return page


@pytest.mark.parametrize('event',['Escape','raijin:source-changed','raijin:project-changed'])
def test_cancel_wave_preview(actions,event):
    page=actions
    page.evaluate('()=>{window.done=verifyWave(3);verifyWave(3)}')
    page.wait_for_function('calls.length===1')
    assert page.evaluate("calls[0].options.managedRead && $('#audit-start').disabled")
    if event=='Escape':
        page.keyboard.press('Escape')
    else:
        page.evaluate("name=>document.dispatchEvent(new Event(name))",event)
    page.evaluate("done")
    page.evaluate('calls[0].resolve({wave_id:3})')
    assert page.evaluate("calls[0].options.signal.aborted && $('#audit-modal').classList.contains('hidden') && !auditWaveId")
    assert page.evaluate("calls.length")==1


def test_wave_preview_pending_then_one_explicit_post(actions):
    page=actions
    page.evaluate('()=>{window.done=verifyWave(3)}')
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:1}})")
    page.wait_for_function("calls.length===2")
    page.evaluate('calls[1].resolve({wave_id:3,objects:2,bytes:300})')
    page.evaluate('done')
    page.evaluate("()=>{$('#audit-confirm').checked=true;updateAuditStartButton();window.post=startDeepAudit();startDeepAudit()}")
    assert page.evaluate("calls.map(c=>c.options.method||'GET')")==['GET','GET','POST']
    page.evaluate("calls[2].resolve({message:'ok'})")
    page.evaluate('post')
    assert page.evaluate('messages')==['ok']


def test_recovery_context_change_during_confirmation(actions):
    page=actions
    page.evaluate('()=>{window.done=recoverImportPipeline(8);recoverImportPipeline(8)}')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].options.managedRead')
    page.evaluate("calls[0].resolve({original_run_id:8,recoverable:true,objects:42,waves:1})")
    page.wait_for_function("typeof confirmAudit==='function'")
    page.evaluate("document.dispatchEvent(new Event('raijin:project-changed'));confirmAudit(true)")
    page.evaluate("done")
    assert page.evaluate('calls.length')==1


def test_wave_audit_updates_terms_in_place_and_does_not_submit(actions):
    page=actions
    page.evaluate("window.done=verifyWave(3);undefined")
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({wave_id:3,objects:2,bytes:300,multipart_evidence_objects:1})")
    page.evaluate('done')
    assert 'possível custo elevado' in page.locator('#audit-modal-content').inner_text()
    page.evaluate("""() => {
      $('#audit-confirm').checked=true;updateAuditStartButton();
      $('#audit-modal-content').focus();
      locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    modal=page.locator('#audit-modal-content')
    assert 'No additional reads from S3' in modal.inner_text()
    assert 'For 1 resumed multipart object(s)' in modal.inner_text()
    assert modal.evaluate('el=>el===document.activeElement')
    assert page.locator('#audit-confirm').is_checked()
    assert page.evaluate("calls.map(c=>c.options.method||'GET')")==['GET']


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
