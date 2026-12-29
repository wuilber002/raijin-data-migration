"""Permission-row feedback uses real catalogs and never repeats cloud requests."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_probe(page,language,permission='s3:ListBucket',scope='SOURCE'):
    page.evaluate('(language)=>setLanguage(language)',language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""({permission,scope})=>{
      window.$=s=>document.querySelector(s);window.projectId=7;window.selected=()=>projectId;
      document.body.insertAdjacentHTML('beforeend','<div id="project-aws-permissions-modal" class="modal"><div class="modal-panel"><div id="project-aws-permissions-content"><table><tbody><tr><td id="capability"></td><td id="permission"></td><td id="resource">old-resource</td><td>HEAD</td><td>UNKNOWN</td><td id="evidence">old-evidence</td><td id="action"></td><td id="observed">—</td></tr></tbody></table></div></div></div>');
      const button=document.createElement('button');button.textContent='Testar';
      Object.assign(button.dataset,{permissionRetry:'',retryScope:scope,retryId:'2',
        probeSourceId:'2',permission,capability:'Discovery remoto (prefixo Salvar/)'});
      $('#action').append(button);$('#permission').textContent=permission;
      window.calls=[];window.streams=[];
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.EventSource=class extends EventTarget{
        constructor(path){super();this.path=path;streams.push(this)}
        close(){this.closed=true}
        send(item){this.dispatchEvent(new MessageEvent('probe',{data:JSON.stringify(item)}))}
      };
      window.sample={id:'job1',scope,source_id:2,permission,prefix:scope==='SOURCE'?'Salvar/':null,
        state:'COMPLETED',updated_at:'2026-12-25T12:34:56Z',result:{checks:[{permission,status:'PASSED',
          resource:'s3://bucket/Salvar',evidence:{aws_code:'AccessDenied',http_status:200,decision:'allowed',
            message:'Falhou',request_id:'9007199254740993'}}]}};
    }""",dict(permission=permission,scope=scope))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const fmt =')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('let confirmationResolver=')))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(',start)])
    start=html.index('function dismissNotification(')
    page.add_script_tag(content=html[start:html.index('function sayProjectMoveComplete(',start)])
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(path='app/static/status-led.js')
    page.evaluate("""()=>{
      const led=RaijinStatusLed.create({state:'muted',label:'UNKNOWN'});led.classList.add('permission-led');
      $('#capability').append(led);
    }""")
    page.add_script_tag(path='app/static/console-panel-reads.js')
    page.add_script_tag(path='app/static/permission-watch.js')
    start=html.index('    function permissionProbeReason(reason)')
    page.add_script_tag(content=html[start:html.index('    function openAwsPermissionReport(report)',start)])
    start=html.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-permission-retry]')")
    page.add_script_tag(content=html[start:html.index('    let permissionReportFlight=',start)])
    return page


def test_live_evidence_uses_authored_message_without_replaying_probe(shell):
    page=install_probe(shell,'pt')
    page.add_script_tag(path='app/static/aws-permission-report-locale.js')
    start_probe(page)
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate("sample.result.checks[0].evidence.message='Ainda não testado.';streams[0].send(sample)")
    page.wait_for_function("!document.querySelector('[data-permission-retry]').disabled")
    for lang, message in [('en','Not tested yet.'),('pt','Ainda não testado.')]:
        page.evaluate('(lang)=>setLanguage(lang)',lang)
        assert message in page.locator('#evidence').inner_text()
    assert page.evaluate('[calls.length,streams.length]') == [1,1]


def start_probe(page):
    page.locator('[data-permission-retry]').click()
    page.wait_for_function('calls.length===1')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('phase',['queued','running','complete','unavailable','error'])
def test_row_feedback_follows_locale_without_replaying_probe(shell,initial,target,phase):
    page=install_probe(shell,initial);start_probe(page)
    if phase=='error':
        page.evaluate("calls[0].reject(Error('Falhou'))")
    elif phase!='queued':
        page.evaluate("calls[0].resolve({id:'job1'})")
        page.wait_for_function('streams.length===1')
        if phase=='running':page.evaluate("streams[0].send({...sample,state:'RUNNING'})")
        elif phase=='complete':page.evaluate('streams[0].send(sample)')
        else:
            page.evaluate('streams[0].onerror()')
            page.wait_for_function('calls.length===2')
            page.evaluate("calls[1].reject(Object.assign(Error('offline'),{status:403}))")
    if phase=='error':page.locator('.notification-message').wait_for()
    if phase=='complete':page.wait_for_function("!document.querySelector('[data-permission-retry]').disabled")
    page.evaluate('(language)=>setLanguage(language)',target)
    button=page.locator('[data-permission-retry]')
    assert button.is_disabled()==(phase not in ('complete','error'))
    if phase in ('queued','running'):
        assert button.inner_text()==page.evaluate("key=>permissionProbeText(key)",phase)
        assert page.locator('#evidence').inner_text()==page.evaluate(
            "key=>permissionProbeText(key)",phase+'Evidence')
    elif phase=='unavailable':
        assert page.locator('#evidence').inner_text()==page.evaluate("permissionProbeText('unavailable')")
        assert button.inner_text()==page.evaluate("permissionProbeText('unavailableLabel')")
    elif phase=='error':
        assert page.locator('#evidence').inner_text()==page.evaluate("permissionProbeText('startError',{details:'Falhou'})")
        assert page.locator('.notification-message').inner_text()==page.evaluate("permissionProbeText('error',{details:'Falhou'})")
    else:
        text=page.locator('#evidence').inner_text()
        assert text.startswith(page.evaluate("permissionProbeText('individual')")+' · PASSED')
        assert 'Falhou' in text and 'Request ID: 9007199254740993' in text
        assert page.locator('#resource').inner_text()=='s3://bucket/Salvar'
        assert page.locator('#observed').inner_text()==page.evaluate("new Date(sample.updated_at).toLocaleString(raijinLocale())")
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1
    assert page.evaluate('streams.length')==(0 if phase in ('queued','error') else 1)
    assert page.evaluate("JSON.parse(calls[0].options.body).prefix")=='Salvar/'


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('accepted',[False,True])
def test_put_consent_updates_in_place_and_never_creates_batch(shell,initial,target,accepted):
    page=install_probe(shell,initial,'s3:PutObject','CONNECTION')
    page.locator('[data-permission-retry]').click()
    page.locator('#confirm-modal').wait_for(state='visible')
    assert ('Executar somente o teste real de PutObject' if initial=='pt' else 'Run only the live PutObject check') in page.locator('#confirm-modal-message').inner_text()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate("permissionProbeText('confirmPut')")
    assert page.locator('#confirm-modal-submit').inner_text()==page.evaluate("permissionProbeText('confirmPutButton')")
    assert page.evaluate('calls.length')==0
    page.evaluate('accepted=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert page.evaluate('calls.length')==0
        return
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')=='/api/migration-projects/7/aws-permission-probes'
    assert page.evaluate('JSON.parse(calls[0].options.body)')==dict(
        scope='CONNECTION',source_id=2,permission='s3:PutObject',prefix=None,confirmed=True)
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send(sample)')
    assert page.evaluate("calls.every(call=>!call.path.includes('batch')&&!call.path.includes('restore'))")


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('reason,key',[
    ('REGION_ALIGNMENT_REQUIRED','reasonRegion'),('CONFIGURATION_CHANGED','reasonChanged'),
    ('PROBE_EXECUTION_ERROR','reasonExecution'),('constructor',None),('CUSTOM_PROVIDER_CODE',None),(None,'noEvidence'),
])
def test_missing_result_reasons_translate_only_known_ui_codes(shell,initial,target,reason,key):
    page=install_probe(shell,initial);start_probe(page)
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate("reason=>streams[0].send({...sample,result:{reason}})",reason)
    page.evaluate('(language)=>setLanguage(language)',target)
    detail=page.evaluate("key=>permissionProbeText(key)",key) if key else reason
    assert page.locator('#evidence').inner_text()==page.evaluate(
        "reason=>permissionProbeText('noResult',{reason})",detail)
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_stale_context_is_not_presented_as_passed_and_led_owner_is_stable(shell,initial,target):
    page=install_probe(shell,initial);start_probe(page)
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send({...sample,context_current:false})')
    page.evaluate("window.probeLed=document.querySelector('.permission-led')")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#evidence').inner_text()==page.evaluate("permissionProbeText('contextChanged')")
    assert page.locator('.permission-led').get_attribute('data-probe-state')=='UNKNOWN'
    assert page.locator('.permission-led').evaluate('node=>node===probeLed')
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('change',[
    "projectId=8","document.querySelector('[data-permission-retry]').remove()",
    "document.querySelector('#project-aws-permissions-modal').classList.add('hidden')",
])
def test_changed_context_before_consent_does_not_submit(change,shell):
    page=install_probe(shell,'en','s3:PutObject','CONNECTION')
    page.locator('[data-permission-retry]').click()
    page.evaluate(change)
    page.evaluate('finishConfirmation(true)')
    assert page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_overlay_cannot_reenable_the_button_while_submission_is_pending(shell,initial,target):
    page=install_probe(shell,initial);start_probe(page)
    page.evaluate('reflectPermissionProbe(sample)')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('[data-permission-retry]').is_disabled()
    assert page.locator('#evidence').inner_text()==page.evaluate("permissionProbeText('queuedEvidence')")
    assert page.evaluate('calls.length')==1
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send(sample)')
    assert page.locator('[data-permission-retry]').is_enabled()


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_completed_button_help_and_large_provider_identity_stay_literal(shell,initial,target):
    page=install_probe(shell,initial);page.set_viewport_size({'width':390,'height':900})
    start_probe(page)
    page.evaluate("calls[0].resolve({id:'job1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send(sample)')
    button=page.locator('[data-permission-retry]');button.focus()
    page.evaluate('window.permissionButton=document.activeElement')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.evaluate('node=>node===permissionButton&&node===document.activeElement')
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    assert page.evaluate("permissionProbeText('help')") in ' '.join(popup.inner_text().split())
    assert not button.get_attribute('title')
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert '9007199254740993' in page.locator('#evidence').inner_text()
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome',['unavailable','more'])
def test_overlay_read_notices_follow_locale_without_another_read(shell,initial,target,outcome):
    page=install_probe(shell,initial)
    html=Path('app/static/index.html').read_text()
    page.evaluate('window.openAwsPermissionReport=report=>{window.activePermissionModalReport=report}')
    start=html.index('    let stopPermissionOverlay;')
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithBatchProbes=',start)])
    page.evaluate('openAwsPermissionReport({project_id:7})')
    page.wait_for_function('calls.length===1')
    if outcome=='unavailable':
        page.evaluate("calls[0].reject(Object.assign(Error('offline'),{status:403}))")
        page.locator('[data-permission-probe-notice]').wait_for()
    else:
        page.evaluate('calls[0].resolve({items:[],more:true})')
        page.locator('.notification-message').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    if outcome=='unavailable':
        assert page.locator('[data-permission-probe-notice]').inner_text()==page.evaluate(
            "permissionProbeText('overlayUnavailable')")
    else:
        assert page.locator('.notification-message').inner_text()==page.evaluate(
            "permissionProbeText('more',{count:fmt(1000)})")
    assert page.evaluate('calls.length')==1
    assert page.evaluate("calls[0].options.method||'GET'")=='GET'
