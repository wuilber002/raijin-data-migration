"""Saved permission history follows locale without replaying or losing context."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_permission_report_table_locale_browser import install_table
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_history(page,language,historical=False,stamp='2026-12-25T12:34:56Z',scope=False):
    install_table(page,language)
    page.evaluate("""({historical,stamp,scope})=>{
      window.historyOpened=[];window.currentReads=[];window.cancelReportReads=0;
      const base=openAwsPermissionReport;
      window.openAwsPermissionReport=report=>{historyOpened.push(report);base(report)};
      window.loadCurrentAwsPermissionReport=project=>new Promise((resolve,reject)=>currentReads.push({project,resolve,reject}));
      window.cancelPermissionReportRead=()=>cancelReportReads++;
      tableReport.historical=historical;tableReport.generated_at=stamp;
      tableReport.scope_changed_since_validation=scope;
      if(historical)tableReport.report_run_id='9007199254740993';
    }""",dict(historical=historical,stamp=stamp,scope=scope))
    html=Path('app/static/index.html').read_text()
    start=html.index('    let permissionReportHistoryRender=')
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithBatchDetails=',start)])
    page.evaluate("""()=>{
      const render=openAwsPermissionReport;
      window.openAwsPermissionReport=report=>{
        render(report);RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),report);
      };openAwsPermissionReport(tableReport);
    }""")
    page.wait_for_function('calls.length===1')
    return page


def finish_page(page,index=0,items=None,more=None):
    page.evaluate('({index,items,more})=>calls[index].resolve({items,next_before_id:more})',
                  dict(index=index,items=items or [],more=more))
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('stamp',['2026-12-25T12:34:56Z',None,'invalid',0])
def test_selected_run_dates_and_option_identity_repaint_without_fetch_or_selection_change(shell,initial,target,stamp):
    page=install_history(shell,initial,True,stamp)
    page.evaluate("""()=>{
      window.originalChoice=document.querySelector('#permission-report-history');
      window.originalOption=originalChoice.selectedOptions[0];originalChoice.focus();
    }""")
    page.evaluate('(language)=>setLanguage(language)',target)
    option=page.locator('#permission-report-history option[value="9007199254740993"]')
    suffix=page.evaluate('stamp=>new Date(stamp).toLocaleString(raijinLocale())',stamp) if stamp is not None and stamp!='invalid' else page.evaluate(
        'key=>t("permissionHistoryUI."+key)','dateMissing' if stamp is None else 'dateInvalid')
    assert option.text_content()=='#9007199254740993 · '+suffix
    assert page.evaluate("originalChoice===document.querySelector('#permission-report-history')")
    assert page.evaluate('originalOption===originalChoice.selectedOptions[0]')
    assert page.evaluate('originalChoice===document.activeElement')
    assert page.locator('#permission-report-history').input_value()=='9007199254740993'
    assert page.locator('#permission-report-history').get_attribute('aria-label')==page.evaluate("t('Histórico de validações AWS')")
    finish_page(page,items=[{'id':'9007199254740993','generated_at':stamp},{'id':12,'generated_at':'2026-12-24T10:00:00Z'}])
    assert option.count()==1 and page.locator('#permission-report-history').input_value()=='9007199254740993'
    assert page.evaluate('calls.length')==1 and page.evaluate('currentReads.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',['provider','invalid-page'])
def test_history_error_retry_and_pending_labels_are_live_without_automatic_retry(shell,initial,target,failure):
    page=install_history(shell,initial)
    if failure=='provider':page.evaluate("calls[0].reject(Error('Falhou'))")
    else:page.evaluate("calls[0].resolve({unexpected:[]})")
    message=page.locator('.notification-message');message.wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    details='Falhou' if failure=='provider' else page.evaluate("t('Página de histórico inválida.')")
    assert message.inner_text()==page.evaluate(
        "details=>t('migrationPermission.historyError',{details})",details)
    more=page.locator('#permission-report-history-more')
    assert more.is_enabled() and more.inner_text()==page.evaluate("t('Tentar histórico novamente')")
    more.click();page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert more.is_disabled() and more.inner_text()==page.evaluate("t('permissionHistoryUI.loadingMore')")
    assert page.evaluate('calls[0].path===calls[1].path')
    finish_page(page,index=1)
    assert more.is_hidden(),more.evaluate("node=>({hidden:node.hidden,display:getComputedStyle(node).display,phase:node.parentElement.permissionHistoryView.phase})")
    assert page.evaluate('[calls.length,currentReads.length,historyOpened.length]')==[2,0,1]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',['provider','project','run'])
def test_failed_run_keeps_previous_snapshot_and_translates_late_error(shell,initial,target,failure):
    page=install_history(shell,initial,True)
    finish_page(page,items=[{'id':12,'generated_at':'2026-12-24T10:00:00Z'}])
    page.select_option('#permission-report-history','12');page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)',target)
    choice=page.locator('#permission-report-history')
    assert choice.is_disabled() and choice.input_value()=='12'
    assert choice.get_attribute('aria-busy')=='true'
    assert choice.get_attribute('data-popup-text')==page.evaluate("t('permissionHistoryUI.loadingRun')")
    if failure=='provider':page.evaluate("calls[1].reject(Error('Falhou'))")
    else:page.evaluate("""failure=>calls[1].resolve({project_id:failure==='project'?8:7,
      historical:true,report_run_id:failure==='run'?99:12})""",failure)
    message=page.locator('.notification-message');message.wait_for()
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert choice.is_enabled() and choice.input_value()=='9007199254740993'
    assert choice.get_attribute('aria-busy')=='false'
    details='Falhou' if failure=='provider' else page.evaluate("t('Execução incompatível com a seleção.')")
    assert message.inner_text()==page.evaluate("details=>t('migrationPermission.openRunError',{details})",details)
    assert page.evaluate('[calls.length,currentReads.length,historyOpened.length]')==[2,0,1]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_page_completion_cannot_reset_an_inflight_run_selection(shell,initial,target):
    page=install_history(shell,initial,True)
    finish_page(page,items=[{'id':12}],more=12)
    page.locator('#permission-report-history-more').click();page.wait_for_function('calls.length===2')
    page.select_option('#permission-report-history','12');page.wait_for_function('calls.length===3')
    page.evaluate('(language)=>setLanguage(language)',target)
    finish_page(page,index=1,items=[{'id':11}])
    assert page.locator('#permission-report-history').input_value()=='12'
    page.evaluate("calls[2].resolve({project_id:8,report_run_id:12,historical:true})")
    page.locator('.notification-message').wait_for()
    assert page.locator('#permission-report-history').input_value()=='9007199254740993'
    assert page.evaluate('historyOpened.length')==1 and page.evaluate('calls.length')==3


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_snapshot_success_and_return_to_current_are_only_operator_driven(shell,initial,target):
    page=install_history(shell,initial)
    finish_page(page,items=[{'id':12,'generated_at':'2026-12-24T10:00:00Z'}])
    page.select_option('#permission-report-history','12');page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)',target)
    page.evaluate("calls[1].resolve({...tableReport,historical:true,report_run_id:12})")
    page.wait_for_function('historyOpened.length===2&&calls.length===3')
    finish_page(page,index=2,items=[{'id':12}])
    assert page.locator('#permission-report-history').input_value()=='12'
    page.select_option('#permission-report-history','')
    page.wait_for_function('currentReads.length===1')
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.locator('#permission-report-history').is_disabled()
    page.evaluate('currentReads[0].resolve(tableReport)')
    page.wait_for_function('historyOpened.length===3&&calls.length===4')
    finish_page(page,index=3)
    assert page.locator('#permission-report-history').input_value()==''
    assert page.evaluate('[calls.length,currentReads.length]')==[4,1]


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('action',['close','project'])
def test_exit_aborts_history_and_ignores_late_page(shell,language,action):
    page=install_history(shell,language)
    page.evaluate("""action=>{
      if(action==='close')closeModal('#project-aws-permissions-modal');
      else {projectId=8;document.dispatchEvent(new Event('raijin:project-changed'));}
    }""",action)
    assert page.evaluate('calls[0].options.signal.aborted')
    page.evaluate("calls[0].resolve({items:[{id:99}]})")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert page.locator('#permission-report-history option[value="99"]').count()==0
    assert page.locator('.notification-message').count()==0
    assert page.evaluate('[calls.length,currentReads.length,historyOpened.length]')==[1,0,1]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('scope,key',[(True,'scopeChanged'),(None,'scopeUnknown'),(False,None)])
def test_scope_warnings_and_historical_readonly_state_relocalize_in_place(shell,initial,target,scope,key):
    page=install_history(shell,initial,True,scope=scope)
    page.evaluate('(language)=>setLanguage(language)',target)
    for button in page.locator('[data-permission-history-readonly]').all():assert button.is_disabled()
    assert page.locator('#permission-report-download-json').is_enabled()
    assert page.locator('[data-permission-history-copy="historicalNotice"]').inner_text()==page.evaluate("permissionHistoryText('historicalNotice')")
    if key:
        assert page.locator('[data-permission-history-copy="'+key+'"]').inner_text()==page.evaluate('key=>permissionHistoryText(key)',key)
    else:
        assert page.locator('[data-permission-history-copy="scopeChanged"],[data-permission-history-copy="scopeUnknown"]').count()==0
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_history_selector_keyboard_help_has_one_live_owner_and_no_read(shell,initial,target):
    page=install_history(shell,initial);page.set_viewport_size({'width':390,'height':900})
    choice=page.locator('#permission-report-history');choice.focus()
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert popup.inner_text()==page.evaluate("t('permissionHistoryUI.historyHelp')")
    assert page.locator('[role="tooltip"]:visible').count()==1
    assert choice.evaluate('node=>node===document.activeElement')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('[calls.length,currentReads.length]')==[1,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_return_to_current_failure_keeps_saved_run_and_live_error(shell,initial,target):
    page=install_history(shell,initial,True);finish_page(page)
    page.select_option('#permission-report-history','');page.wait_for_function('currentReads.length===1')
    page.evaluate('(language)=>setLanguage(language)',target)
    page.evaluate("currentReads[0].reject(Error('Falhou'))")
    message=page.locator('.notification-message');message.wait_for()
    assert page.locator('#permission-report-history').input_value()=='9007199254740993'
    assert message.inner_text()==page.evaluate("t('migrationPermission.openRunError',{details:'Falhou'})")
    assert page.evaluate('[calls.length,currentReads.length,historyOpened.length]')==[1,1,1]


@pytest.mark.parametrize('language',['en','pt'])
def test_late_catalog_keeps_readable_history_and_recovers_without_replaying_reads(shell,language):
    page=install_history(shell,language,True)
    page.evaluate("""()=>{
      window.savedTranslation=t;window.t=undefined;refreshPermissionHistoryLocale();
      window.originalHistoryOption=document.querySelector('#permission-report-history').selectedOptions[0];
    }""")
    assert page.locator('[data-permission-history-view] label').inner_text()=='Execution'
    assert 'permissionHistoryUI.' not in page.locator('[data-permission-history-view]').inner_text()
    page.evaluate("window.t=savedTranslation;document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.locator('[data-permission-history-view] label').inner_text()==page.evaluate("t('Execução')")
    assert page.evaluate("originalHistoryOption===document.querySelector('#permission-report-history').selectedOptions[0]")
    assert page.evaluate('[calls.length,currentReads.length]')==[1,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_more_button_help_is_live_and_does_not_fetch_a_page_on_focus(shell,initial,target):
    page=install_history(shell,initial);finish_page(page,items=[{'id':12}],more=12)
    page.set_viewport_size({'width':390,'height':900})
    button=page.locator('#permission-report-history-more');button.focus()
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("t('Carregar anteriores')")
    assert page.evaluate("t('permissionHistoryUI.moreHelp')") in ' '.join(popup.inner_text().split())
    assert button.evaluate('node=>node===document.activeElement')
    assert page.locator('[role="tooltip"]:visible').count()==1
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('[calls.length,currentReads.length]')==[1,0]
