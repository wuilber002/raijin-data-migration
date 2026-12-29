"""Permission report tables and CSV reuse snapshots, not cloud reads."""
import csv
import io
import json
import os
from pathlib import Path

import pytest
from test_console_locale_audit_browser import shell
from test_permission_probe_locale_browser import install_probe
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_table(page,language,value='2026-12-25T12:34:56Z',status='PASSED',message='Falhou',certification=False):
    install_probe(page,language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""({value,status,message})=>{
      $('#project-aws-permissions-modal').remove();
      window.tableCheck={capability:'Discovery remoto (prefixo Salvar/)',permission:'s3:ListBucket',
        resource:'s3://Salvar/Fechar',method:'REAL',status,validated_at:value,
        evidence:{message,decision:'allowed',aws_code:'AccessDenied',http_status:200},
        scope:'SOURCE',scope_id:2,probe_source_id:2,
        probe_metadata:{method:'REAL',may_cost:true,effect:'READ'}};
      window.tableReport={project_id:7,project_name:'Salvar',ready:false,counts:{PASSED:1},
        connections:[{connection_label:'Salvar',control_bucket:'Fechar',region:'Salvar',checks:[tableCheck]}],
        sources:[{source_name:'Fechar',region:'Salvar',checks:[tableCheck]}]};
      window.bytes=value=>String(value);
    }""",dict(value=value,status=status,message=message))
    for marker in ['    function awsPermissionHelp(', '    function awsPermissionCheckMarkup(',
                   '    function openAwsPermissionReport(report)']:
        start=html.index(marker)
        page.add_script_tag(content=html[start:html.index('\n',start)])
    start=html.index('    const openAwsPermissionReportWithTableActions=')
    page.add_script_tag(content=html[start:html.index('    const permissionBatchDefaults=',start)])
    markers=['    const openAwsPermissionReportWithValidationTimes=',
             '    const openAwsPermissionReportWithActionsAndDates=']
    if certification:
        markers+=['    const openAwsPermissionReportWithOperationalProgress=',
                  '    const openAwsPermissionReportWithPermanentWaveLink=']
    markers+=['    const openAwsPermissionReportWithLeds=']
    for marker in markers:
        start=html.index(marker)
        page.add_script_tag(content=html[start:html.index('\n',start)])
    if certification:
        start=html.index('    const openAwsPermissionReportWithBatchDetails=')
        page.add_script_tag(content=html[start:html.index('    let stopPermissionOverlay;',start)])
    page.add_script_tag(path='app/static/aws-permission-report-locale.js')
    page.evaluate("""()=>{
      openAwsPermissionReport(tableReport);
      const table=$('#project-aws-permissions-content').querySelectorAll('table')[1];
      table.insertAdjacentHTML('beforebegin','<p><button type="button">Test source</button></p>');
      RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
    }""")
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('value',[None,'2026-12-25T12:34:56Z','invalid',0])
@pytest.mark.parametrize('status',['PASSED','UNKNOWN','FAILED'])
def test_dates_headers_evidence_and_identities_repaint_in_place(shell,initial,target,value,status):
    page=install_table(shell,initial,value,status,message='')
    page.evaluate("""()=>{
      const root=$('#project-aws-permissions-content');
      window.originalRow=root.querySelector('tbody tr');window.originalAction=originalRow.querySelector('button');
      originalAction.focus();
    }""")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate("originalRow===$('#project-aws-permissions-content tbody tr')")
    assert page.evaluate('originalAction===document.activeElement')
    heading=page.locator('h3[data-permission-connection-index]')
    assert page.evaluate("RaijinAwsPermissionReportLocale.copy('connection',{name:'Salvar'})") in heading.inner_text()
    assert 'Fechar' in heading.inner_text() and 'Salvar' in heading.locator('small').inner_text()
    tables=page.locator('#project-aws-permissions-content table')
    for index in range(2):
        table=tables.nth(index)
        assert table.locator('th').all_text_contents()==page.evaluate(
            "['capability','permission','resource','evidence','action','validatedAt'].map(key=>RaijinAwsPermissionReportLocale.copy(key))")
        cells=table.locator('tbody tr').first.locator('td')
        assert cells.nth(0).inner_text().startswith(page.evaluate("RaijinAwsPermissionReportLocale.capability(tableCheck.capability)"))
        assert cells.nth(1).locator('code').inner_text()=='s3:ListBucket'
        assert cells.nth(2).inner_text()=='s3://Salvar/Fechar'
        assert 'AWS: AccessDenied · HTTP 200 · IAM: allowed' in cells.nth(3).inner_text()
        if value is None:
            assert cells.nth(5).inner_text()==page.evaluate("RaijinAwsPermissionReportLocale.copy('notValidated')")
        elif value=='invalid':
            assert cells.nth(5).inner_text()==page.evaluate("RaijinAwsPermissionReportLocale.copy('invalidDate')")
        else:
            assert cells.nth(5).inner_text()==page.evaluate("""value=>{
              const date=new Date(value);
              return date.toLocaleDateString(raijinLocale())+'\\n'+date.toLocaleTimeString(raijinLocale(),
                {hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false});
            }""",value)
    assert page.locator('h3[data-permission-source-index="0"]').inner_text()=='Fechar Salvar'
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


def test_authored_evidence_switches_without_changing_provider_data(shell):
    raw = 'Ainda não testado.'
    page = install_table(shell, 'pt', message=raw)
    cell = page.locator('#project-aws-permissions-content tbody tr').first.locator('td').nth(3)
    for lang, expected in [('pt', raw), ('en', 'Not tested yet.'), ('pt', raw)]:
        page.evaluate('(lang)=>setLanguage(lang)', lang)
        assert cell.inner_text().endswith(expected)
        assert expected in page.evaluate('RaijinAwsPermissionReportLocale.csv(tableReport)')
        assert page.evaluate('tableCheck.evidence.message') == raw
        catalog = json.loads(Path('app/static/locales/pt-BR.json').read_text())
        target = json.loads(Path('app/static/locales/en-US.json').read_text()) if lang == 'en' else catalog
        cases = {v:target[k] for k,v in catalog.items() if k.startswith('permissionReportTable.evidence.')}
        assert len(cases) >= 16
        assert page.evaluate("""cases=>cases.every(([message,expected])=>{
          const render=RaijinAwsPermissionReportLocale.evidenceMessage;
          return render({message})===expected && render({message,exception:'ClientError'})===message
            && render({message:message+'X'})===message+'X';
        })""", list(cases.items()))
    assert page.evaluate('[calls.length,streams.length]') == [0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_raw_provider_evidence_and_selection_are_not_translated(shell,language):
    page=install_table(shell,language)
    page.evaluate("""()=>{
      const text=$('#project-aws-permissions-content tbody tr').cells[3].firstChild.firstChild;
      const selection=getSelection(),range=document.createRange();
      range.selectNodeContents(text);selection.removeAllRanges();selection.addRange(range);
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert page.evaluate("getSelection().toString()")=='AWS: AccessDenied · HTTP 200 · IAM: allowed · Falhou'
    assert page.locator('#project-aws-permissions-content tbody tr').first.locator('td').nth(3).inner_text().endswith('Falhou')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_csv_keeps_twelve_columns_quoting_codes_names_and_selected_locale(shell,language):
    page=install_table(shell,language)
    raw='Salvar/"dados";\n二'
    page.evaluate("""raw=>{
      tableReport.connections[0].connection_label=raw;
      tableCheck.evidence.message=raw;tableCheck.role='arn:aws:iam::123:role/Salvar';
      tableCheck.capability='Leitura para transferência (prefixo '+raw+')';
    }""",raw)
    content=page.evaluate('RaijinAwsPermissionReportLocale.csv(tableReport)')
    assert content.startswith('\ufeff') and '\r\n' in content
    rows=list(csv.reader(io.StringIO(content.lstrip('\ufeff')),delimiter=';'))
    assert len(rows)==3 and all(len(row)==12 for row in rows)
    assert rows[0]==page.evaluate(
        "['scope','origin','role','capability','permission','resource','method','result','validatedAt','awsCode','http','evidence'].map(key=>RaijinAwsPermissionReportLocale.copy(key))")
    assert rows[1][0]==page.evaluate("RaijinAwsPermissionReportLocale.copy('connectionScope')")
    assert rows[1][1]==raw and rows[1][2]=='arn:aws:iam::123:role/Salvar'
    assert rows[1][3]==page.evaluate('RaijinAwsPermissionReportLocale.capability(tableCheck.capability)')
    assert rows[1][4:8]==['s3:ListBucket','s3://Salvar/Fechar','REAL','PASSED']
    assert rows[1][8]==page.evaluate('new Date(tableCheck.validated_at).toLocaleString(raijinLocale())')
    assert rows[1][9:11]==['AccessDenied','200']
    assert rows[1][11]=='AWS: AccessDenied · HTTP 200 · '+raw
    assert rows[2][0]=='SOURCE' and rows[2][1]=='Fechar · Salvar'
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_detached_report_bindings_cannot_overwrite_new_probe_nodes(shell,language):
    page=install_table(shell,language)
    page.evaluate("""()=>{
      const row=$('#project-aws-permissions-content tbody tr');
      row.cells[3].textContent='Literal newer probe evidence';
      row.cells[5].textContent='Literal newer probe timestamp';
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    cells=page.locator('#project-aws-permissions-content tbody tr').first.locator('td')
    assert cells.nth(3).inner_text()=='Literal newer probe evidence'
    assert cells.nth(5).inner_text()=='Literal newer probe timestamp'
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('status',['PASSED','UNKNOWN','FAILED'])
def test_absent_evidence_never_claims_an_unconfirmed_check_was_authorized(shell,language,status):
    page=install_table(shell,language,status=status)
    page.evaluate("""()=>{
      tableCheck.evidence={};openAwsPermissionReport(tableReport);
      RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    cell=page.locator('#project-aws-permissions-content tbody tr').first.locator('td').nth(3)
    key='authorized' if status=='PASSED' else 'unconfirmed'
    assert cell.inner_text()==page.evaluate('key=>RaijinAwsPermissionReportLocale.copy(key)',key)
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_capability_translation_is_limited_to_authored_templates(shell,language):
    page=install_table(shell,language)
    cases=[
        ('Assumir role de migração','assume',{}),('Região e topologia do bucket','location',{}),
        ('Região do bucket de controle','controlRegion',{}),
        ('Listar manifestos e relatórios do Batch','listBatch',{}),
        ('Gravar manifesto produtivo','writeManifest',{}),('Criar job Batch produtivo','createJob',{}),
        ('Delegar role ao Batch','passRole',{}),('Leitura de objetos versionados','versioned',{}),
        ('Discovery remoto (prefixo Salvar/)','discovery',{'prefix':'Salvar/'}),
        ('Leitura para transferência (prefixo Fechar/)','read',{'prefix':'Fechar/'}),
        ('Certificação operacional de s3:CreateJob','certify',{'permission':'s3:CreateJob'}),
        ('Simulação IAM de iam:PassRole','simulate',{'permission':'iam:PassRole'})]
    for raw,key,values in cases:
        assert page.evaluate('raw=>RaijinAwsPermissionReportLocale.capability(raw)',raw)==page.evaluate(
            '([key,values])=>RaijinAwsPermissionReportLocale.copy(key,values)',[key,values])
    for raw in ['Salvar','constructor','PROVIDER_UNKNOWN','Discovery remoto (prefixo Salvar/) changed']:
        assert page.evaluate('raw=>RaijinAwsPermissionReportLocale.capability(raw)',raw)==raw
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_missing_catalog_falls_back_readably_and_recovers_without_remount_or_read(shell,language):
    page=install_table(shell,language)
    page.evaluate("""()=>{
      window.originalTranslation=t;window.t=undefined;
      RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
      window.originalRow=$('#project-aws-permissions-content tbody tr');
      window.originalReport=JSON.stringify(tableReport);
    }""")
    assert page.locator('#project-aws-permissions-content th').first.inner_text()=='Capability'
    assert 'permissionReportTable.' not in page.locator('#project-aws-permissions-content').inner_text()
    page.evaluate("""()=>{
      window.t=originalTranslation;
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert page.locator('#project-aws-permissions-content th').first.inner_text()==page.evaluate("t('permissionReportTable.capability')")
    assert page.evaluate("originalRow===$('#project-aws-permissions-content tbody tr')")
    page.evaluate('RaijinAwsPermissionReportLocale.csv(tableReport)')
    assert page.evaluate('JSON.stringify(tableReport)===originalReport')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_unrecognized_table_structure_is_not_reinterpreted(shell,language):
    page=install_table(shell,language)
    page.evaluate("""()=>{
      const table=$('#project-aws-permissions-content table');
      table.tHead.rows[0].cells[5].removeAttribute('data-permission-validated-at');
      table.rows[1].cells[5].textContent='Literal alternate layout';
      RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert page.locator('#project-aws-permissions-content tbody tr').first.locator('td').nth(5).inner_text()=='Literal alternate layout'
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_download_help_keeps_keyboard_focus_and_selected_language(shell,initial,target):
    page=install_table(shell,initial);page.set_viewport_size({'width':390,'height':900})
    button=page.locator('#project-aws-permissions-download');button.focus()
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("t('permissionReportTable.downloadCsv')")
    assert page.evaluate("t('permissionReportTable.csvHelp')") in ' '.join(popup.inner_text().split())
    assert button.evaluate('node=>node===document.activeElement')
    assert not button.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('[calls.length,streams.length]')==[0,0]
