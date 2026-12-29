"""Individual-check CSV formatting and export lifecycle use no cloud operations."""
import csv
import io
import os
import pytest
from test_console_locale_audit_browser import shell
from test_permission_report_help_locale_browser import install_help
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_export(page,language):
    install_help(page,language)
    page.evaluate("""()=>{
      window.exportPage={items:[{scope:'SOURCE',source_id:'9007199254740993',permission:'s3:GetObject',
        prefix:'Salvar/Fechar',state:'COMPLETED',updated_at:'2026-12-25T12:34:56Z',
        result:{checks:[{status:'PASSED',method:'REAL',resource:'arn:aws:s3:::Salvar/Fechar',
          evidence:{aws_code:'AccessDenied',http_status:200,request_id:'req-123',
            decision:'allowed',message:'Falhou;\\n"quoted"'}}]}}],more:false};
      window.downloads=[];window.exportBlobs=[];window.revoked=[];window.failClick=false;
      URL.createObjectURL=blob=>{const url='blob:export-'+exportBlobs.length;exportBlobs.push(blob);return url};
      URL.revokeObjectURL=url=>revoked.push(url);
      const click=HTMLAnchorElement.prototype.click;
      HTMLAnchorElement.prototype.click=function(){
        if(this.download){if(failClick)throw Error('Falhou');downloads.push({name:this.download,url:this.href});}
        else click.call(this);
      };
      window.originalExportPage=JSON.stringify(exportPage);
    }""")
    return page


def test_individual_csv_localizes_authored_message_only(shell):
    page=install_export(shell,'pt')
    start_export(page)
    page.evaluate("""()=>{
      setLanguage('en');
      exportPage.items[0].result.checks[0].evidence.message='Ainda não testado.';
      calls[0].resolve(exportPage);
    }""")
    page.wait_for_function('downloads.length===1')
    content=page.evaluate('exportBlobs[0].text()')
    assert 'Not tested yet.' in content and '"Scope"' in content and '"Resource"' in content
    assert page.evaluate('calls.length')==1


def start_export(page):
    page.locator('#project-aws-permissions-individual-download').click()
    page.wait_for_function('calls.length===1')


def parse(content):
    assert content.startswith('\ufeff')
    return list(csv.reader(io.StringIO(content[1:]),delimiter=';'))


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('partial',[False,True])
def test_single_read_pending_copy_and_download_use_current_locale(shell,initial,target,partial):
    page=install_export(shell,initial);start_export(page)
    button=page.locator('#project-aws-permissions-individual-download')
    assert page.evaluate('calls[0].path')=='/api/migration-projects/7/aws-permission-probes'
    assert page.evaluate('calls[0].options.method') is None
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.is_disabled() and button.get_attribute('aria-busy')=='true'
    assert button.inner_text()==page.evaluate("t('permissionIndividualCsv.pending')")
    page.evaluate("document.querySelector('#project-aws-permissions-individual-download').onclick()")
    assert page.evaluate('calls.length')==1 and page.evaluate('downloads.length')==0
    page.evaluate('partial=>calls[0].resolve({...exportPage,more:partial})',partial)
    page.wait_for_function('downloads.length===1')
    assert button.is_enabled() and button.get_attribute('aria-busy')=='false'
    assert page.evaluate('downloads[0].name')=='raijin-permissoes-individuais-7.csv'
    assert page.evaluate('async()=>Array.from(new Uint8Array(await exportBlobs[0].arrayBuffer()).slice(0,3))')==[239,187,191]
    rows=parse(page.evaluate("async()=>new TextDecoder('utf-8',{ignoreBOM:true}).decode(await exportBlobs[0].arrayBuffer())"))
    assert len(rows)==2 and all(len(row)==14 for row in rows)
    assert rows[1][0:5]==['SOURCE','9007199254740993','s3:GetObject','Salvar/Fechar','COMPLETED']
    assert rows[1][5:13]==['PASSED','REAL','arn:aws:s3:::Salvar/Fechar','AccessDenied','200','req-123','allowed','Falhou;\n"quoted"']
    assert rows[1][13]==page.evaluate('new Date(exportPage.items[0].updated_at).toLocaleString(raijinLocale())')
    if partial:
        page.evaluate('(language)=>setLanguage(language)',initial)
        assert page.locator('.notification-message').inner_text()==page.evaluate(
            "t('permissionIndividualCsv.limited',{limit:(1000).toLocaleString(raijinLocale())})")
    else:assert page.locator('.notification-message').count()==0
    assert page.evaluate('[calls.length,downloads.length,revoked.length]')==[1,1,1]
    assert page.evaluate('JSON.stringify(exportPage)===originalExportPage')


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('value',['2026-12-25T12:34:56Z',None,'UNKNOWN_TIMESTAMP',0])
def test_csv_keeps_schema_ids_and_date_missingness_without_reading(shell,language,value):
    page=install_export(shell,language)
    page.evaluate('value=>exportPage.items[0].updated_at=value',value)
    rows=parse(page.evaluate('RaijinPermissionIndividualCsv.csv(exportPage)'))
    assert len(rows[0])==14
    assert rows[0]==(['Scope','Source ID','Permission','Prefix','State','Result','Method','Resource',
        'AWS code','HTTP','Request ID','IAM decision','Evidence','Updated at'] if language=='en' else
        ['Escopo','Source ID','Permissão','Prefixo','Estado','Resultado','Método','Recurso',
        'Código AWS','HTTP','Request ID','Decisão IAM','Evidência','Atualizado em'])
    expected='' if value is None else value if value=='UNKNOWN_TIMESTAMP' else page.evaluate(
        'value=>new Date(value).toLocaleString(raijinLocale())',value)
    assert rows[1][13]==expected
    assert rows[1][1]=='9007199254740993'
    assert page.evaluate('[calls.length,downloads.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_formula_escaping_quoting_empty_results_and_payload_are_preserved(shell,language):
    page=install_export(shell,language)
    for raw in ['=SUM(1,2)','\t+command',' -command','@command','\r=command','\n=command','plain;"quoted"\n二']:
        page.evaluate('raw=>exportPage.items[0].result.checks[0].evidence.message=raw',raw)
        rows=parse(page.evaluate('RaijinPermissionIndividualCsv.csv(exportPage)'))
        expected=raw if raw.startswith('plain') else "'"+raw
        assert rows[1][12]==expected
        assert page.evaluate('exportPage.items[0].result.checks[0].evidence.message')==raw
    assert len(parse(page.evaluate('RaijinPermissionIndividualCsv.csv({items:[]})')))==1
    assert page.evaluate('[calls.length,downloads.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',['provider','page','row','checks','click'])
def test_export_errors_relocalize_without_retry_or_partial_artifact(shell,initial,target,failure):
    page=install_export(shell,initial);start_export(page)
    page.evaluate("""failure=>{
      if(failure==='provider')calls[0].reject(Error('Falhou'));
      else {
        failClick=failure==='click';
        calls[0].resolve(failure==='page'?{}:failure==='row'?{items:[null]}:
          failure==='checks'?{items:[{result:{checks:{}}}]}:exportPage);
      }
    }""",failure)
    page.locator('.notification-message').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    detail='Falhou' if failure in ('provider','click') else page.evaluate("t('permissionIndividualCsv.invalidPage')")
    assert page.locator('.notification-message').inner_text()==page.evaluate(
        "details=>t('migrationPermission.exportError',{details})",detail)
    assert page.locator('#project-aws-permissions-individual-download').is_enabled()
    assert page.evaluate('[calls.length,downloads.length,revoked.length]')==[1,0,1 if failure=='click' else 0]


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('change',['close','project','return','replace'])
def test_stale_export_is_aborted_and_cannot_download_or_notify(shell,language,change):
    page=install_export(shell,language);start_export(page)
    page.evaluate("""change=>{
      if(change==='close')closeModal('#project-aws-permissions-modal');
      else if(change==='replace')drawHelp();
      else {
        projectId=8;document.dispatchEvent(new Event('raijin:project-changed'));
        if(change==='return'){projectId=7;document.dispatchEvent(new Event('raijin:project-changed'));}
      }
    }""",change)
    page.wait_for_function('calls[0].options.signal.aborted')
    page.evaluate('calls[0].resolve(exportPage)')
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert page.evaluate('[calls.length,downloads.length,exportBlobs.length]')==[1,0,0]
    assert page.locator('.notification-message').count()==0


@pytest.mark.parametrize('language',['en','pt'])
def test_disabled_or_foreign_context_does_not_start_an_export(shell,language):
    page=install_export(shell,language)
    page.evaluate("document.querySelector('#project-aws-permissions-individual-download').disabled=true")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    button=page.locator('#project-aws-permissions-individual-download')
    assert button.is_disabled()
    page.evaluate("document.querySelector('#project-aws-permissions-individual-download').onclick()")
    assert page.evaluate('calls.length')==0
    page.evaluate("projectId=8;document.querySelector('#project-aws-permissions-individual-download').disabled=false")
    button.click()
    assert page.locator('.notification-message').inner_text()==page.evaluate("t('permissionIndividualCsv.wrongContext')")
    assert page.evaluate('[calls.length,downloads.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_mobile_header_and_live_keyboard_help_keep_focus_and_fit(shell,initial,target):
    page=install_export(shell,initial);page.set_viewport_size({'width':390,'height':900})
    button=page.locator('#project-aws-permissions-individual-download');button.focus()
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("t('Baixar CSV dos testes individuais')")
    assert page.evaluate("t('permissionIndividualCsv.help')") in ' '.join(popup.inner_text().split())
    assert button.evaluate('node=>node===document.activeElement')
    assert page.locator('[role="tooltip"]:visible').count()==1 and not button.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert button.evaluate("node=>node.closest('.modal-header').scrollWidth<=node.closest('.modal-header').clientWidth+1")
    assert page.evaluate('[calls.length,downloads.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('mode',['historical','no_history'])
def test_existing_export_eligibility_is_not_broadened(shell,language,mode):
    page=install_export(shell,language)
    page.evaluate('mode=>{tableReport[mode]=true;drawHelp()}',mode)
    assert page.locator('#project-aws-permissions-individual-download').count()==0
    assert page.evaluate('[calls.length,downloads.length]')==[0,0]
