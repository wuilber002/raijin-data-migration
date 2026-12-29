"""Operational restore certification UI; every provider operation is simulated."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_permission_probe_locale_browser import install_probe
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_certification(page,language,mode='create',live=False):
    install_probe(page,language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""mode=>{
      window.reportReads=[];window.openedReports=[];window.migrationRefreshes=0;
      window.loadCurrentAwsPermissionReport=(project,options)=>new Promise((resolve,reject)=>reportReads.push({project,options,resolve,reject}));
      window.refreshMigration=async()=>{migrationRefreshes++;if(window.failMigrationRefresh)throw Error('Falhou')};
      const candidate={source_id:2,source_name:'Salvar',eligible:true,storage_class:'DEEP_ARCHIVE'};
      if(mode==='new')Object.assign(candidate,{existing_wave_id:64,status:'COMPLETED'});
      if(mode==='existing')Object.assign(candidate,{existing_wave_id:64,status:'RESTORING'});
      if(mode==='unavailable')Object.assign(candidate,{source_id:null,eligible:false,reason:'Falhou'});
      window.certificationReport={project_id:7,connections:[{restore_test:candidate,checks:[]}]};
      window.openAwsPermissionReport=report=>{
        openedReports.push(report);
        const content=$('#project-aws-permissions-content');content.replaceChildren();
        for(const [index,connection] of (report.connections||[]).entries()){
          const heading=document.createElement('h3');heading.dataset.permissionConnectionIndex=String(index);
          heading.textContent='Profile '+index;content.append(heading);
          const chain=document.createElement('section');chain.className='permission-operational-chain';
          if(connection.restore_test?.existing_wave_id){
            const status=document.createElement('span');status.className='permission-wave-status';
            status.textContent=connection.restore_test.status;chain.append(status);
          }
          content.append(chain);
        }
      };
    }""",mode)
    start=html.index('    const restoreCertificationDefaults=')
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithConnectionControls=',start)])
    start=html.index('    const openAwsPermissionReportWithTableActions=')
    page.add_script_tag(content=html[start:html.index('    const permissionBatchDefaults=',start)])
    start=html.index("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')")
    # The report launcher has its own fixture and requires the project toolbar.
    page.add_script_tag(content=html[start:html.index('    const permissionReportReadDefaults=',start)])
    if live:
        start=html.index('    const operationalCertificationStreams=')
        end=html.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-probe-batch-source]')",start)
        page.add_script_tag(content=html[start:end])
    page.evaluate('openAwsPermissionReport(certificationReport)')
    return page


def begin_request(page):
    page.locator('[data-connection-restore-test]').click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')


def accept_receipt(page,receipt=None):
    page.evaluate("receipt=>calls[0].resolve(receipt)",receipt or {'project_id':7,'source_id':2,'wave_id':123456,'reused':False})
    page.wait_for_function('reportReads.length===1')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('mode',['create','new'])
@pytest.mark.parametrize('accepted',[False,True])
def test_restore_consent_relocalizes_without_changing_paid_scope(shell,initial,target,mode,accepted):
    page=install_certification(shell,initial,mode)
    button=page.locator('[data-connection-restore-test]')
    page.evaluate("document.querySelector('[data-connection-restore-test]').dataset.requestedPermission='s3:CreateJob'")
    button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    message=page.locator('#confirm-modal-message').inner_text()
    assert message==page.evaluate("mode=>restoreCertificationPrompt(mode==='new','s3:CreateJob')",mode)
    assert ('custo AWS' if target=='pt' else 'AWS charges') in message
    assert 'PutObject' in message and 'CreateJob' in message and 'PassRole' in message
    assert page.evaluate('calls.length')==0 and page.evaluate('reportReads.length')==0
    page.evaluate('accepted=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert page.evaluate('calls.length')==0 and button.is_enabled()
        assert button.evaluate('node=>node===document.activeElement')
        return
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')=='/api/migration-projects/7/sources/2/restore-permission-test'
    assert page.evaluate('JSON.parse(calls[0].options.body)')=={
        'confirmed':True,'new_attempt':mode=='new','restore_tier':'BULK','restore_days':3}
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert button.is_disabled() and page.evaluate('calls.length')==1
    accept_receipt(page)
    page.evaluate('reportReads[0].resolve(certificationReport)')
    page.wait_for_function('migrationRefreshes===1')
    assert page.evaluate('calls.length')==1 and page.evaluate('reportReads.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome',['queued','reused','report-failed','migration-failed','request-failed'])
def test_receipts_and_refresh_failures_remain_distinct_and_live(shell,initial,target,outcome):
    page=install_certification(shell,initial)
    begin_request(page)
    if outcome=='request-failed':
        page.evaluate("calls[0].reject(Error('Falhou'))")
        page.locator('.notification-message').wait_for()
    else:
        accept_receipt(page,{'project_id':7,'wave_id':'9007199254740993','reused':outcome=='reused'})
        if outcome=='report-failed':page.evaluate("reportReads[0].reject(Error('Falhou'))")
        else:
            page.evaluate("failMigrationRefresh="+('true' if outcome=='migration-failed' else 'false'))
            page.evaluate('reportReads[0].resolve(certificationReport)')
        page.wait_for_function('migrationRefreshes===1')
    page.evaluate('(language)=>setLanguage(language)',target)
    values={'id':'9007199254740993','details':'Falhou'}
    if outcome=='request-failed':
        expected=page.evaluate("restoreCertificationText('requestError',{details:'Falhou'})")
        assert page.locator('.notification-message').inner_text()==expected
        assert page.locator('[data-connection-restore-test]').is_enabled()
    else:
        key='reused' if outcome=='reused' else 'queued'
        assert page.evaluate("({key,values})=>restoreCertificationText(key,values)",dict(key=key,values=values)) in page.locator('#notification-stack').inner_text()
        if outcome in ('report-failed','migration-failed'):
            key='reportError' if outcome=='report-failed' else 'refreshError'
            assert page.evaluate("({key,values})=>restoreCertificationText(key,values)",dict(key=key,values=values)) in page.locator('#notification-stack').inner_text()
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('receipt',[{},None,{'wave_id':0},{'project_id':8,'wave_id':123}])
def test_incomplete_receipt_never_claims_a_wave_or_repeats_restore(shell,initial,target,receipt):
    page=install_certification(shell,initial);begin_request(page)
    page.evaluate('receipt=>calls[0].resolve(receipt)',receipt)
    page.wait_for_function('reportReads.length===1')
    page.evaluate("reportReads[0].reject(Error('Falhou'))")
    page.wait_for_function('migrationRefreshes===1')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').inner_text()==page.evaluate("restoreCertificationText('receiptUnavailable')")
    button=page.locator('[data-connection-restore-test]')
    assert button.is_disabled()
    assert button.inner_text()==page.evaluate("restoreCertificationText('unconfirmedLabel')")
    page.evaluate("document.querySelector('[data-connection-restore-test]').click()")
    assert page.evaluate('calls.length')==1 and page.evaluate('reportReads.length')==1


@pytest.mark.parametrize('change',[
    "projectId=8","document.querySelector('[data-connection-restore-test]').remove()",
    "document.querySelector('#project-aws-permissions-modal').classList.add('hidden')",
    "document.querySelector('[data-connection-restore-test]').dataset.sourceId='3'",
    "document.querySelector('[data-connection-restore-test]').dataset.newAttempt='true'",
])
def test_changed_confirmation_context_cannot_start_an_old_restore(shell,change):
    page=install_certification(shell,'en')
    page.locator('[data-connection-restore-test]').click()
    page.evaluate(change)
    page.evaluate('finishConfirmation(true)')
    assert page.evaluate('calls.length')==0 and page.evaluate('reportReads.length')==0


@pytest.mark.parametrize('outcome',['accepted','rejected'])
def test_late_reply_does_not_reopen_report_for_another_project(shell,outcome):
    page=install_certification(shell,'en');begin_request(page)
    page.evaluate("""outcome=>{
      projectId=8;
      if(outcome==='accepted')calls[0].resolve({project_id:7,wave_id:123});
      else calls[0].reject(Error('Falhou'));
    }""",outcome)
    assert page.evaluate('reportReads.length')==0 and page.evaluate('migrationRefreshes')==0
    assert page.locator('.notification-message').count()==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('state',[
    {'certified':True,'terminal':True},{'evidence_recorded':True,'terminal':True},
    {'status':'RESTORING'},{'status':'FUTURE_PROVIDER_STATUS'},{'phase':'unavailable'},{'phase':'reconnecting'},
])
def test_certification_stream_relocalizes_cached_evidence_without_reopening(shell,initial,target,state):
    page=install_certification(shell,initial,'existing',live=True)
    assert page.evaluate('streams.length')==1
    if state.get('phase')=='unavailable':
        page.evaluate("streams[0].dispatchEvent(new Event('unavailable'))")
    elif state.get('phase')=='reconnecting':
        page.evaluate('streams[0].onerror()')
    else:
        page.evaluate("state=>streams[0].dispatchEvent(new MessageEvent('certification',{data:JSON.stringify(state)}))",state)
    node=page.locator('.permission-wave-status')
    page.evaluate('window.certificationStatusOwner=document.querySelector(".permission-wave-status")')
    page.evaluate('(language)=>setLanguage(language)',target)
    if state.get('phase'):expected=page.evaluate("key=>restoreCertificationText(key)",state['phase'])
    elif state.get('certified'):expected=page.evaluate("restoreCertificationText('certified')")
    elif state.get('evidence_recorded'):expected=page.evaluate("restoreCertificationText('contextUnconfirmed')")
    else:expected=state['status'].replace('_',' ')
    assert node.text_content()==expected
    assert node.evaluate('node=>node===certificationStatusOwner')
    assert page.evaluate('streams.length')==1 and page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('mode',['create','new','existing','unavailable'])
def test_control_labels_help_and_disabled_state_remain_owned_by_the_candidate(shell,initial,target,mode):
    page=install_certification(shell,initial,mode)
    page.set_viewport_size({'width':390,'height':950})
    button=page.locator('[data-connection-restore-test]')
    disabled=button.is_disabled()
    if not disabled:button.focus()
    else:button.hover()
    page.evaluate('window.certificationButton=document.querySelector("[data-connection-restore-test]")')
    before=button.get_attribute('data-source-id')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.evaluate('node=>node===certificationButton')
    assert button.is_disabled()==disabled and button.get_attribute('data-source-id')==before
    box=button.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    key={'create':'create','new':'newAttempt','existing':'existingLabel','unavailable':'noEligible'}[mode]
    assert button.inner_text()==page.evaluate("key=>restoreCertificationText(key,{id:'64',status:'RESTORING'})",key)
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert not button.get_attribute('title') and page.evaluate('calls.length')==0


def test_missing_candidate_in_first_connection_cannot_shift_another_connections_scope(shell):
    page=install_certification(shell,'en')
    page.evaluate("""()=>{
      certificationReport.connections=[{}, {restore_test:{source_id:22,eligible:true,existing_wave_id:222,status:'COMPLETED'}},
        {restore_test:{source_id:33,eligible:true}}];
      openAwsPermissionReport(certificationReport);
    }""")
    buttons=page.locator('[data-connection-restore-test]')
    assert buttons.count()==2
    assert buttons.nth(0).get_attribute('data-source-id')=='22'
    assert buttons.nth(0).get_attribute('data-new-attempt')=='true'
    assert buttons.nth(1).get_attribute('data-source-id')=='33'
    assert buttons.nth(1).get_attribute('data-new-attempt') is None
    assert buttons.nth(0).inner_text()==page.evaluate("restoreCertificationText('newAttempt')")
    assert buttons.nth(1).inner_text()==page.evaluate("restoreCertificationText('create')")


@pytest.mark.parametrize('leave',["document.dispatchEvent(new Event('raijin:project-changed'))","$('#project-aws-permissions-modal').classList.add('hidden')"])
def test_leaving_certification_context_closes_only_its_existing_stream(shell,leave):
    page=install_certification(shell,'en','existing',live=True)
    page.evaluate(leave)
    page.wait_for_function('streams[0].closed===true')
    assert page.evaluate('streams.length')==1 and page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_unconfirmed_receipt_and_refresh_failure_never_claim_certification_confirmed(shell,initial,target):
    page=install_certification(shell,initial);begin_request(page)
    page.evaluate('calls[0].resolve({})')
    page.wait_for_function('reportReads.length===1')
    page.evaluate("failMigrationRefresh=true;reportReads[0].reject(Error('Falhou'))")
    page.wait_for_function("document.querySelectorAll('.notification-message').length===2")
    page.evaluate('(language)=>setLanguage(language)',target)
    expected=page.evaluate("restoreCertificationText('unconfirmedRefreshError',{details:'Falhou'})")
    assert page.locator('.notification-message').last.inner_text()==expected
    assert page.locator('[data-connection-restore-test]').is_disabled() and page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_existing_active_certification_is_consulted_without_another_restore(shell,initial,target):
    page=install_certification(shell,initial,'existing')
    page.locator('[data-connection-restore-test]').click()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').inner_text()==page.evaluate("restoreCertificationText('existingHelp')")
    assert page.locator('#confirm-modal').is_hidden()
    assert page.evaluate('calls.length')==0 and page.evaluate('reportReads.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_authored_refusals_translate_while_provider_and_source_identity_stay_literal(shell,initial,target):
    page=install_certification(shell,initial)
    failures=[
        ('Explicit operator approval is required before requesting a real AWS restore','backendApproval'),
        ('Migration project not found','backendProject'),('Active source not found in this project','backendSource'),
        ('Source changed during certification; retry after reviewing it.','backendChanged'),
        ('A região descoberta do bucket e um perfil regional ativo da conexão devem estar alinhados para usar esta source.','backendRegion'),
        ('A certificação anterior ainda não terminou; acompanhe a wave existente.','backendPending'),
        ('A certificação anterior ainda possui tarefa ativa; aguarde a conclusão.','backendActive'),
        ('Uma tentativa anterior não possui confirmação do job Batch; reconcilie-a antes de outra certificação.','backendMissingJob'),
        ('O job Batch anterior não tem estado terminal confirmado; reconcilie-o antes de outra certificação.','backendUncertainJob'),
    ]
    page.evaluate('(language)=>setLanguage(language)',target)
    for message,key in failures:
        assert page.evaluate("message=>restoreCertificationFailure(Error(message))",message)==page.evaluate(
            "key=>restoreCertificationText(key)",key)
    message="A source 'Salvar O'Reilly' não possui objeto descoberto, desatribuído e comprovadamente arquivado para criar a certificação real de restore. Execute novo discovery e, para Intelligent-Tiering, use a pesquisa HeadObject de subtier antes de tentar novamente."
    assert page.evaluate("message=>restoreCertificationFailure(Error(message))",message)==page.evaluate(
        "restoreCertificationText('backendNoCandidate',{name:\"Salvar O'Reilly\"})")
    for literal in ['Falhou','constructor','PROVIDER_UNKNOWN_CODE']:
        assert page.evaluate("message=>restoreCertificationFailure(Error(message))",literal)==literal
    assert page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_existing_wave_identity_and_long_state_fit_narrow_report(shell,initial,target):
    page=install_certification(shell,initial,'existing')
    page.set_viewport_size({'width':390,'height':950})
    page.evaluate("""()=>{
      certificationReport.connections[0].restore_test.existing_wave_id=1234567890;
      certificationReport.connections[0].restore_test.status='READY_FOR_RESTORE';
      openAwsPermissionReport(certificationReport);
    }""")
    page.evaluate('(language)=>setLanguage(language)',target)
    button=page.locator('[data-connection-restore-test]')
    assert '#1234567890' in button.inner_text()
    box=button.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
