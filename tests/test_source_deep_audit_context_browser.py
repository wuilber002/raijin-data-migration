"""Source audit previews must authorize only the original selection."""
import json
import os
import re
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
    page.add_script_tag(content=shell[shell.index('let recoveryPreview='):shell.index('const loadWavesWithPipelineHistory=')])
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


def install_pipeline_confirmation(page):
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>');
      window.ask=(message,options)=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=options.confirmLabel;
        window.confirmAction=resolve;
      });
      window.fmt=value=>value.toLocaleString(locale);
      window.switchLanguage=value=>{locale=value;document.dispatchEvent(new Event('raijin:language-changed'))};
      window.say=(message,severity)=>messages.push({message,severity});
      window.notice=index=>messages[index].message();
    }""")


@pytest.mark.parametrize('release', [True, False])
def test_pipeline_confirmation_switches_languages_without_replaying_actions(actions, release):
    page=actions
    install_pipeline_confirmation(page)
    page.evaluate("""release=>{
      const action=release?()=>releasePipelineRestoreValidation(8,99):()=>recoverImportPipeline(8);
      window.done=action();action();
    }""", release)
    if not release:
        page.wait_for_function('calls.length===1')
        page.evaluate('calls[0].resolve({original_run_id:8,recoverable:true,objects:2048,waves:3})')
    page.wait_for_function('typeof confirmAction==="function"')
    message=page.locator('#confirm-modal-message')
    assert ('wave #99' if release else '2.048') in message.inner_text()
    page.focus('#confirm-modal-submit')
    page.evaluate("switchLanguage('en-US')")
    assert ('potentially billable' if release else 'Recover 2,048') in message.inner_text()
    assert page.locator('#confirm-modal-submit:focus').inner_text()==('Release next waves' if release else 'Recover pipeline')
    assert page.evaluate('calls.length')==(0 if release else 1)
    page.evaluate('confirmAction(true)')
    page.wait_for_function("calls.at(-1)?.options.method==='POST'")
    page.evaluate("""()=>{
      switchLanguage('pt-BR');
      window.loadEvents=async()=>{throw Error('refresh')};
      calls.at(-1).resolve({successor_run_id:44});
    }""")
    page.evaluate('done')
    assert ('Pipeline #8 liberado' if release else 'execução #44') in page.evaluate('notice(0)')
    assert page.evaluate('messages[1].severity')=='warning'
    page.evaluate("switchLanguage('en-US')")
    assert ('Pipeline #8 was released' if release else 'run #44') in page.evaluate('notice(0)')
    assert 'without repeating' in page.evaluate('notice(1)')
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1


def test_release_is_not_confirmed_after_source_change(actions):
    install_pipeline_confirmation(actions)
    actions.evaluate("""()=>{
      window.done=releasePipelineRestoreValidation(8,99);
      document.dispatchEvent(new Event('raijin:source-changed'));confirmAction(true);
    }""")
    actions.evaluate('done')
    assert actions.evaluate('calls.length')==0


def test_recovery_uses_translated_blockers_and_preserves_ids(actions):
    install_pipeline_confirmation(actions)
    actions.evaluate("()=>{window.done=recoverImportPipeline(8)}")
    actions.wait_for_function('calls.length===1')
    actions.evaluate("""()=>{
      calls[0].resolve({original_run_id:8,recoverable:false,blockers:[
        'The project transfer lane is drained','Wave #41 still has active task #872',
        'Another active pipeline already owns this source (run #7)']});
    }""")
    actions.evaluate('done')
    assert 'A tarefa #872 da wave #41' in actions.evaluate('notice(0)')
    assert 'execução #7' in actions.evaluate('notice(0)')
    actions.evaluate("switchLanguage('en-US')")
    assert 'Wave #41 still has active task #872' in actions.evaluate('notice(0)')
    assert actions.evaluate('calls.length')==1


def test_every_pipeline_assessment_blocker_has_a_localized_message(actions):
    source=Path('app/main.py').read_text()
    end=source.index('@app.get("/api/pipeline-runs/{run_id}/recovery-preview")')
    assessment=source[source.rindex('blockers: list[str]',0,end):end]
    reasons=re.findall(r'blockers\.append\(f?"([^"]+)"\)',assessment)
    assert len(reasons)==assessment.count('blockers.append(')>=20
    examples=[re.sub(r'\{[^}]+\}','72',reason.replace('{wave.status}','PAUSED')) for reason in reasons]
    for language in ['pt-BR','en-US']:
        translated=actions.evaluate("""([language,examples])=>{
          locale=language;return examples.map(pipelineHistoryReason)
        }""",[language,examples])
        for original,message in zip(examples,translated):
            assert message and 'migrationPipelineHistory.' not in message and '{{' not in message, original
            assert message.count('#72')==original.count('#72')
            if language=='pt-BR':
                assert message!=original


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
