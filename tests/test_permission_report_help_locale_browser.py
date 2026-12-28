"""AWS permission explanations follow locale without executing the explained action."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_permission_report_table_locale_browser import install_table
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_help(page,language,permission='s3:ListBucket',method='REAL',effect='READ',status='PASSED'):
    install_table(page,language)
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(path='app/static/permission-individual-export.js')
    start=html.index('    const openAwsPermissionReportWithBatchProbes=')
    page.add_script_tag(content=html[start:html.index('    // Keep the explanatory emoji',start)])
    start=html.index('    const openAwsPermissionReportWithProbeIndicators=')
    page.add_script_tag(content=html[start:html.index('    const operationalCertificationStreams=',start)])
    page.evaluate("""({permission,method,effect,status})=>{
      tableCheck.permission=permission;tableCheck.status=status;
      tableCheck.probe_metadata={method,effect,may_cost:true,requires_confirmation:effect==='WRITE'};
      window.drawHelp=()=>{
        openAwsPermissionReport(tableReport);
        RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
      };drawHelp();
      window.originalHelpReport=JSON.stringify(tableReport);
    }""",dict(permission=permission,method=method,effect=effect,status=status))
    return page


PERMISSIONS=[
    ('sts:AssumeRole','helpAssume'),('s3:GetBucketLocation','helpBucketRegion'),
    ('s3:ListBucket','helpList'),('s3:GetObject','helpRead'),('s3:GetObjectVersion','helpVersion'),
    ('s3:PutObject','helpWrite'),('s3:RestoreObject','helpRestore'),('iam:PassRole','helpPassRole'),
    ('s3:CreateJob','helpCreateJob'),('Falhou','helpOther'),('constructor','helpOther')]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('permission,key',PERMISSIONS)
def test_permission_explanation_updates_live_and_preserves_raw_permission(shell,initial,target,permission,key):
    page=install_help(shell,initial,permission)
    page.set_viewport_size({'width':390,'height':900})
    owner=page.locator('.permission-help').first;owner.focus()
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    expected=permission+': '+page.evaluate('key=>t("permissionReportTable."+key)',key)
    assert ' '.join(popup.inner_text().split())==' '.join(expected.split())
    assert owner.get_attribute('aria-label')==page.evaluate(
        'permission=>t("permissionReportTable.permissionInfo",{permission})',permission)
    assert owner.evaluate('node=>node===document.activeElement')
    assert page.locator('.permission-name-help code').first.text_content()==permission
    assert not owner.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('JSON.stringify(tableReport)===originalHelpReport')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_combined_permissions_keep_order_and_unknown_technical_values(shell,language):
    page=install_help(shell,language,'s3:CreateJob · iam:PassRole · Falhou')
    owner=page.locator('.permission-help').first;owner.focus()
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    expected=page.evaluate("""()=>[
      's3:CreateJob: '+t('permissionReportTable.helpCreateJob'),
      'iam:PassRole: '+t('permissionReportTable.helpPassRole'),
      'Falhou: '+t('permissionReportTable.helpOther')].join('\\n\\n')""")
    assert owner.get_attribute('data-popup-text')==expected
    assert ' '.join(page.locator('#raijin-context-tooltip').inner_text().split())==' '.join(expected.split())
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('method,effect,label,key',[
    ('REAL','READ','probeReal','probeRealHelp'),('SIMULATED','READ','probeSimulation','probeSimulationHelp'),
    ('REAL','READ','probeCost','probeCostHelp'),('REAL','READ','probeRead','probeReadHelp'),
    ('REAL','WRITE','probeWrite','probeWriteHelp')])
def test_capability_icons_keep_metadata_and_live_help(shell,initial,target,method,effect,label,key):
    page=install_help(shell,initial,method=method,effect=effect)
    initial_label=page.evaluate('key=>t("permissionReportTable."+key)',label)
    owner=page.locator('table tbody tr').first.locator('.permission-probe-icons .help')
    owner=next(item for item in owner.all() if item.get_attribute('aria-label')==initial_label)
    owner.focus();popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert owner.get_attribute('aria-label')==page.evaluate('key=>t("permissionReportTable."+key)',label)
    assert popup.inner_text()==page.evaluate('key=>t("permissionReportTable."+key)',key)
    assert owner.evaluate('node=>node===document.activeElement')
    assert not owner.get_attribute('title')
    assert page.evaluate('JSON.stringify(tableReport)===originalHelpReport')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('status',['PASSED','FAILED','UNKNOWN','UNVERIFIABLE','NOT_APPLICABLE','Falhou'])
def test_recorded_result_help_preserves_status_and_colors(shell,initial,target,status):
    page=install_help(shell,initial,status=status)
    owner=page.locator('table tbody tr .permission-led').first
    expected_state='success' if status=='PASSED' else 'error' if status=='FAILED' else 'muted'
    assert owner.get_attribute('data-state')==expected_state
    owner.focus();page.evaluate('(language)=>setLanguage(language)',target)
    assert owner.get_attribute('data-state')==expected_state
    assert owner.get_attribute('aria-label')==page.evaluate(
        'status=>t("permissionReportTable.resultLabel",{status})',status)
    assert page.locator('#raijin-context-tooltip').inner_text()==page.evaluate(
        'status=>t("permissionReportTable.resultHelp",{status})',status)
    assert not owner.get_attribute('title')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('status',['PASSED','FAILED'])
def test_disabled_placeholder_action_translates_without_becoming_executable(shell,language,status):
    page=install_help(shell,language,status=status)
    page.evaluate("""()=>{
      delete tableCheck.scope;delete tableCheck.scope_id;delete tableCheck.probe_metadata;drawHelp();
    }""")
    button=page.locator('table tbody tr').first.locator('td').nth(4).locator('button')
    button.hover()
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert button.is_disabled()
    assert button.inner_text()==page.evaluate("t('permissionReportTable.testLabel')")
    assert button.get_attribute('data-tooltip-description')==page.evaluate("t('permissionReportTable.disabledCheckHelp')")
    assert page.evaluate("t('permissionReportTable.disabledCheckHelp')") in ' '.join(popup.inner_text().split())
    assert not button.get_attribute('title')
    button.evaluate('node=>node.click()')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_newer_individual_result_replaces_snapshot_led_without_old_help_returning(shell,language):
    page=install_help(shell,language,status='FAILED')
    page.evaluate("""()=>{
      const button=document.querySelector('table tbody tr [data-permission-retry]');
      window.originalResult=document.querySelector('table tbody tr .permission-led');
      renderPermissionProbe(button,{item:{state:'COMPLETED',updated_at:'2026-12-25T12:34:56Z',
        result:{checks:[{permission:'s3:ListBucket',status:'PASSED',evidence:{message:'Falhou'}}]}}});
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    led=page.locator('table tbody tr .permission-led').first
    assert page.evaluate('!originalResult.isConnected')
    assert led.get_attribute('data-probe-state')=='PASSED'
    assert led.get_attribute('aria-label')=='PASSED'
    assert 'Falhou' in page.locator('table tbody tr').first.locator('td').nth(3).inner_text()
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_legacy_capability_labels_translate_in_rows_and_csv_but_not_customer_text(shell,initial,target):
    import csv
    import io
    page=install_help(shell,initial)
    cases=[
        ('Configuração da conexão AWS','connectionConfig'),('Configuração regional AWS','regionalConfig'),
        ('Executar restore Batch e processar manifesto/relatório','executeRestore'),
        ('Gravar objeto de teste no bucket de controle','writeTest'),('Identidade AWS','identity'),
        ('Sessão da conexão AWS','connectionSession'),
        ('Submeter job Batch e delegar role (certificação operacional)','submitBatch'),
        ('Testes do bucket da source','sourceTests'),('Salvar',None)]
    for raw,key in cases:
        page.evaluate('(language)=>setLanguage(language)',initial)
        page.evaluate('raw=>{tableCheck.capability=raw;drawHelp();}',raw)
        page.evaluate('(language)=>setLanguage(language)',target)
        expected=page.evaluate('key=>t("permissionReportTable."+key)',key) if key else raw
        assert page.locator('table tbody tr').first.locator('td').nth(0).inner_text().startswith(expected)
        content=page.evaluate('RaijinAwsPermissionReportLocale.csv(tableReport)')
        rows=list(csv.reader(io.StringIO(content.lstrip('\ufeff')),delimiter=';'))
        assert rows[1][3]==expected
        assert page.evaluate('tableCheck.capability')==raw
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_mouse_help_uses_same_live_popup_without_running_the_explained_permission(shell,initial,target):
    page=install_help(shell,initial,'s3:RestoreObject')
    owner=page.locator('.permission-help').first;owner.hover()
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    assert page.locator('[role="tooltip"]:visible').count()==1
    page.evaluate('(language)=>setLanguage(language)',target)
    expected='s3:RestoreObject: '+page.evaluate("t('permissionReportTable.helpRestore')")
    assert ' '.join(popup.inner_text().split())==' '.join(expected.split())
    assert page.locator('[role="tooltip"]:visible').count()==1
    page.mouse.move(0,0);popup.wait_for(state='hidden')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]
