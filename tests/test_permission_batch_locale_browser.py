"""Project and grouped AWS checks retain consent, progress and locale ownership."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_permission_probe_locale_browser import install_probe
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_batch(page,language,kind='project',role='MIGRATION'):
    install_probe(page,language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""({kind,role})=>{
      const area=document.createElement('div');area.className=kind==='project'?'permission-role-test':'';
      const button=document.createElement('button');button.id='batch-under-test';button.type='button';
      if(kind==='project'){button.dataset.permissionRun='';button.dataset.permissionRole=role;}
      else{button.dataset.probeBatchSource='2';button.dataset.probeBatchScope=kind==='source'?'SOURCE':'CONNECTION';}
      area.append(button);$('#project-aws-permissions-content').prepend(area);
      window.batchItem={...sample,id:'first',state:'COMPLETED'};
    }""",dict(kind=kind,role=role))
    start=html.index('    const permissionBatchDefaults=')
    page.add_script_tag(content=html[start:html.index("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-permission-template]')",start)])
    start=html.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-probe-batch-source]')")
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithBatchLocale=',start)])
    page.evaluate('localizePermissionBatchControls()')
    return page


def approve(page):
    page.locator('#batch-under-test').click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('kind',['project','source','connection'])
@pytest.mark.parametrize('accepted',[False,True])
def test_batch_consent_is_live_and_each_scope_submits_only_once(shell,initial,target,kind,accepted):
    page=install_batch(shell,initial,kind)
    button=page.locator('#batch-under-test');button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    if initial=='pt':assert 'Executar' in page.locator('#confirm-modal-message').inner_text()
    else:assert 'Run' in page.locator('#confirm-modal-message').inner_text()
    page.evaluate('(language)=>setLanguage(language)',target)
    key='confirmProject' if kind=='project' else 'confirmGroup'
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate("key=>permissionBatchText(key)",key)
    assert page.locator('#confirm-modal-submit').inner_text()==page.evaluate("permissionBatchText('confirmLabel')")
    assert page.evaluate('calls.length')==0
    page.evaluate('accepted=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert page.evaluate('calls.length')==0
        assert button.evaluate('node=>node===document.activeElement')
        return
    page.wait_for_function('calls.length===1')
    assert button.is_disabled()
    assert button.get_attribute('aria-label')==page.evaluate("permissionBatchText('queued')")
    assert page.evaluate('calls[0].path')=='/api/migration-projects/7/aws-permission-batches'
    assert page.evaluate('JSON.parse(calls[0].options.body)')==(
        {'scope':'PROJECT'} if kind=='project' else {'scope':kind.upper() if kind=='source' else 'CONNECTION','source_id':2})
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert button.is_disabled() and page.evaluate('calls.length')==1
    page.evaluate("calls[0].resolve({id:'batch1',total:2})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send(batchItem)')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("permissionBatchText('progress',{completed:fmt(1),total:fmt(2)})")
    assert button.is_disabled()
    page.evaluate("streams[0].send({...batchItem,id:'second'})")
    assert button.is_enabled()
    key='completeProject' if kind=='project' else 'completeGroup'
    assert page.locator('.notification-message').last.inner_text()==page.evaluate("key=>permissionBatchText(key)",key)
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.locator('.notification-message').last.inner_text()==page.evaluate("key=>permissionBatchText(key)",key)
    assert page.evaluate('calls.length')==1 and page.evaluate('streams.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('kind',['project','source','connection'])
@pytest.mark.parametrize('failure',['request','watch'])
def test_batch_errors_keep_provider_detail_and_never_repeat_execution(shell,initial,target,kind,failure):
    page=install_batch(shell,initial,kind);approve(page)
    button=page.locator('#batch-under-test')
    if failure=='request':
        page.evaluate("calls[0].reject(Error('Falhou'))")
        page.locator('.notification-message').wait_for()
    else:
        page.evaluate("calls[0].resolve({id:'batch1',total:2})")
        page.wait_for_function('streams.length===1')
        page.evaluate('streams[0].onerror()')
        page.wait_for_function('calls.length===2')
        page.evaluate("calls[1].reject(Object.assign(Error('offline'),{status:403}))")
    page.evaluate('(language)=>setLanguage(language)',target)
    if failure=='request':
        key='projectError' if kind=='project' else 'groupError'
        assert page.locator('.notification-message').inner_text()==page.evaluate(
            "key=>permissionBatchText(key,{details:'Falhou'})",key)
        assert button.is_enabled()
    else:
        assert button.inner_text()==page.evaluate("permissionBatchText('unavailable')")
        assert button.is_disabled()
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('kind',['project','source','connection'])
def test_repeated_progress_does_not_duplicate_completed_items(shell,initial,target,kind):
    page=install_batch(shell,initial,kind);approve(page)
    page.evaluate("calls[0].resolve({id:'batch1',total:2})")
    page.wait_for_function('streams.length===1')
    page.evaluate('streams[0].send(batchItem);streams[0].send(batchItem);streams[0].send(batchItem)')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#batch-under-test').inner_text()==page.evaluate(
        "permissionBatchText('progress',{completed:fmt(1),total:fmt(2)})")
    assert page.locator('#batch-under-test').is_disabled()
    assert page.locator('.notification-message').count()==0
    assert page.evaluate('calls.length')==1 and page.evaluate('streams.length')==1


@pytest.mark.parametrize('language',['en','pt'])
def test_batch_operations_role_keeps_its_separate_explicit_certification_gate(shell,language):
    page=install_batch(shell,language,role='BATCH_OPERATION')
    page.locator('#batch-under-test').click()
    assert page.locator('.notification-message').inner_text()==page.evaluate("permissionBatchText('batchRequiresApproval')")
    assert page.locator('#confirm-modal').is_hidden()
    assert page.evaluate('calls.length')==0 and page.evaluate('streams.length')==0


@pytest.mark.parametrize('kind',['project','source','connection'])
@pytest.mark.parametrize('change',["projectId=8","$('#batch-under-test').remove()","$('#project-aws-permissions-modal').classList.add('hidden')"])
def test_changed_context_during_confirmation_does_not_start_a_batch(shell,kind,change):
    page=install_batch(shell,'en',kind)
    page.locator('#batch-under-test').click()
    page.evaluate(change)
    page.evaluate('finishConfirmation(true)')
    assert page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('width',[390,1440])
@pytest.mark.parametrize('kind',['project','source','connection'])
def test_ready_labels_and_keyboard_help_relocalize_in_place(shell,initial,target,width,kind):
    page=install_batch(shell,initial,kind);page.set_viewport_size({'width':width,'height':950})
    button=page.locator('#batch-under-test');button.focus()
    page.evaluate('window.batchButton=document.activeElement')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.evaluate('node=>node===batchButton&&node===document.activeElement')
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    assert page.evaluate("permissionBatchText('readHelp')") in ' '.join(popup.inner_text().split())
    assert not button.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=width
    assert page.evaluate('calls.length')==0 and page.evaluate('streams.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_progress_numbers_are_localized_without_rescanning_or_restarting(shell,initial,target):
    page=install_batch(shell,initial)
    page.evaluate("renderPermissionBatchControl($('#batch-under-test'),{kind:'project',phase:'running',completed:1234,total:5678})")
    page.evaluate('(language)=>setLanguage(language)',target)
    button=page.locator('#batch-under-test')
    assert button.inner_text()==page.evaluate("permissionBatchText('progress',{completed:fmt(1234),total:fmt(5678)})")
    box=button.bounding_box();caption=button.locator('[data-permission-batch-caption]').bounding_box()
    assert box and caption and caption['x']>=box['x'] and caption['x']+caption['width']<=box['x']+box['width']
    assert caption['y']>=box['y'] and caption['y']+caption['height']<=box['y']+box['height']
    assert page.evaluate('calls.length')==0 and page.evaluate('streams.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_readonly_controls_remain_disabled_on_language_change(shell,initial,target):
    page=install_batch(shell,initial)
    page.evaluate("$('#batch-under-test').disabled=true")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#batch-under-test').is_disabled()
    assert page.locator('#batch-under-test').get_attribute('data-tooltip-description')==page.evaluate(
        "permissionBatchText('disabledHelp')")
    assert page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_missing_batch_total_is_not_reported_as_zero_or_finished(shell,initial,target):
    page=install_batch(shell,initial);approve(page)
    page.evaluate("calls[0].resolve({id:'batch1'})")
    page.wait_for_function('streams.length===1')
    page.evaluate("streams[0].send({...batchItem,state:'RUNNING'})")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#batch-under-test').inner_text()==page.evaluate(
        "permissionBatchText('progress',{completed:fmt(0),total:permissionBatchText('unknown')})")
    assert page.locator('#batch-under-test').is_disabled()
    assert page.locator('.notification-message').count()==0 and page.evaluate('calls.length')==1


@pytest.mark.parametrize('kind',['project','source','connection'])
@pytest.mark.parametrize('outcome',['accepted','rejected'])
def test_late_batch_reply_does_not_attach_a_watch_to_another_project(shell,kind,outcome):
    page=install_batch(shell,'en',kind);approve(page)
    page.evaluate("""outcome=>{
      projectId=8;
      if(outcome==='accepted')calls[0].resolve({id:'batch1',total:2});
      else calls[0].reject(Error('Falhou'));
    }""",outcome)
    assert page.evaluate('calls.length')==1 and page.evaluate('streams.length')==0
    assert page.locator('.notification-message').count()==0
