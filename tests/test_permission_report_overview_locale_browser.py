"""Report overview uses cached facts and retains live certification ownership."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_permission_report_table_locale_browser import install_table
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_overview(page,language,mode='existing'):
    install_table(page,language,certification=True)
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const bytes =')))
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    icons=next(line for line in html.splitlines() if line.strip().startswith("content.querySelectorAll('.permission-operational-chain li').forEach"))
    page.add_script_tag(content="window.decorateOverviewIcons=()=>{const content=$('#project-aws-permissions-content');"+icons+"};")
    page.evaluate("""mode=>{
      const wave={source_id:2,source_name:'Salvar',wave_name:'Fechar',eligible:true,
        object_key:'Salvar/"<sample>&"',storage_class:'DEEP_ARCHIVE',size_bytes:201853434,
        retention_applies:true,restore_days:3,restore_tier:'BULK',batch_job_id:'Fechar',
        batch_job_status:'Active',batch_report_key:'Salvar/Fechar.csv'};
      if(mode!=='candidate'&&mode!=='none')Object.assign(wave,{existing_wave_id:'9007199254740993',status:'RESTORING'});
      if(mode==='intelligent')Object.assign(wave,{storage_class:'INTELLIGENT_TIERING',retention_applies:false});
      if(mode==='missing')Object.assign(wave,{source_name:null,object_key:null,size_bytes:null,storage_class:null,
        restore_days:null,restore_tier:null,batch_job_id:null,batch_job_status:null,batch_report_key:null});
      if(mode==='zero')Object.assign(wave,{size_bytes:0,restore_days:0});
      tableReport.connections[0].restore_test=mode==='none'?{eligible:false,reason:'Nenhum objeto arquivado elegível foi encontrado.'}:wave;
      if(mode==='certified')tableReport.connections[0].checks[0].method='BATCH_COMPLETION_REPORT';
      tableReport.counts={PASSED:'9007199254740993',FAILED:0,UNKNOWN:1234};
      tableReport.note='Prévia local: nenhuma permissão é confirmada até que o teste real seja executado.';
      window.drawOverview=()=>{
        openAwsPermissionReport(tableReport);decorateOverviewIcons();
        RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
      };drawOverview();
    }""",mode)
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('known',[False,True])
def test_changed_scope_preview_notice_relocalizes_but_unknown_provider_note_stays_literal(shell,initial,target,known):
    page=install_overview(shell,initial)
    raw=('A configuração mudou ou não pôde ser comprovada desde o relatório anterior. Exibindo a configuração atual sem presumir permissões; o relatório anterior permanece no histórico.'
        if known else 'Falhou')
    page.evaluate('note=>{tableReport.note=note;drawOverview()}',raw)
    expected=page.evaluate("t('permissionReportTable.scopeChangedNote')") if known else raw
    notice=page.locator('#project-aws-permissions-content > p').filter(has_text=expected).element_handle()
    assert notice is not None
    page.evaluate('(language)=>setLanguage(language)',target)
    assert notice.inner_text()==(page.evaluate("t('permissionReportTable.scopeChangedNote')") if known else raw)
    assert page.evaluate('tableReport.note')==raw
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('mode',['existing','candidate','intelligent','missing','zero','none','certified'])
def test_overview_chain_facts_and_unknowns_follow_locale_without_recreating_nodes(shell,initial,target,mode):
    page=install_overview(shell,initial,mode)
    page.evaluate("""()=>{
      const chain=document.querySelector('.permission-operational-chain');
      window.originalChain=chain;window.originalList=chain.querySelector('ol');
      window.originalIcon=chain.querySelector('.s3-tier-icon');
      window.originalStatus=chain.querySelector('.permission-wave-status');
      window.originalReport=JSON.stringify(tableReport);
      chain.querySelector('h4 .help').focus();
    }""")
    page.evaluate('(language)=>setLanguage(language)',target)
    chain=page.locator('.permission-operational-chain')
    assert chain.locator('h4').inner_text().startswith(page.evaluate("t('permissionReportTable.chainTitle')"))
    assert page.evaluate("originalChain===document.querySelector('.permission-operational-chain')")
    assert page.evaluate('originalList===originalChain.querySelector("ol")')
    assert page.evaluate('originalIcon===originalChain.querySelector(".s3-tier-icon")')
    assert page.evaluate('originalStatus===originalChain.querySelector(".permission-wave-status")')
    assert page.evaluate('originalChain.querySelector("h4 .help")===document.activeElement')
    assert chain.locator('ol code').all_text_contents()==[
        's3:PutObject','iam:PassRole','s3:CreateJob','s3:GetObject','s3:RestoreObject','s3:PutObject','s3:GetObject']
    for index,key in enumerate(['writeManifestStep','passRoleStep','createJobStep','readManifestStep',
                               'requestRestoreStep','writeReportStep','readReportStep']):
        assert page.evaluate('key=>t("permissionReportTable."+key)',key) in chain.locator('li').nth(index).inner_text()
    state='PASSED' if mode=='certified' else 'UNKNOWN' if mode in ('none','candidate') else page.evaluate("t('permissionReportTable.inProgress')")
    assert chain.locator('li .permission-led').first.get_attribute('aria-label')==state
    summary=page.locator('[data-permission-report-summary]')
    assert summary.locator('b').inner_text()==page.evaluate("t('permissionReportTable.summaryPending')")
    expected=page.evaluate("""()=>t('permissionReportTable.summaryCounts',{
      passed:BigInt('9007199254740993').toLocaleString(raijinLocale()),failed:(0).toLocaleString(raijinLocale())})+
      t('permissionReportTable.summaryUnknown',{unknown:(1234).toLocaleString(raijinLocale())})+'.'""")
    assert summary.locator('span').inner_text()==expected
    if mode not in ('none','candidate'):
        assert chain.locator('[data-permission-certification-wave]').inner_text()=='Fechar'
        assert chain.locator('[data-permission-certification-wave]').get_attribute('data-wave-id')=='9007199254740993'
    if mode=='none':
        assert chain.locator('[data-permission-certification-detail]').count()==0
        assert page.evaluate("t('permissionReportTable.noArchived')") in chain.inner_text()
    else:
        detail=chain.locator('[data-permission-certification-detail]')
        if mode=='missing':
            for key in ['unidentifiedObject','sizeUnavailable','tierUnavailable','notSubmitted','waiting','unavailable']:
                assert page.evaluate('key=>t("permissionReportTable."+key)',key) in detail.inner_text()
        else:
            assert detail.locator('code').first.inner_text()=='Salvar/"<sample>&"'
            assert page.evaluate('bytes(tableReport.connections[0].restore_test.size_bytes)') in detail.inner_text()
            if mode!='candidate':
                assert detail.locator('code').nth(1).inner_text()=='Fechar'
                assert detail.locator('code').nth(2).inner_text()=='Salvar/Fechar.csv'
                key='retentionNotApplicable' if mode=='intelligent' else 'retentionValue'
                assert page.evaluate('key=>t("permissionReportTable."+key,{days:tableReport.connections[0].restore_test.restore_days})',key) in detail.inner_text()
    assert page.evaluate('JSON.stringify(tableReport)===originalReport')
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('selector,key',[
    ('h4 .help','chainHelp'),('li .help','realStepHelp'),
    ('li .help','costStepHelp'),('li .help','writeStepHelp'),
    ('.s3-tier-icon','tierHelp'),('li .permission-led','inProgress')])
def test_open_help_keeps_keyboard_owner_and_viewport_on_language_change(shell,initial,target,selector,key):
    page=install_overview(shell,initial)
    page.set_viewport_size({'width':390,'height':900})
    position={'costStepHelp':1,'writeStepHelp':2}.get(key,0)
    help_node=page.locator('.permission-operational-chain').locator(selector).nth(position)
    help_node.focus();popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    values=page.evaluate("({tier:'DEEP_ARCHIVE',size:bytes(201853434)})")
    expected=page.evaluate('([key,values])=>t("permissionReportTable."+key,values)',[key,values])
    assert ' '.join(popup.inner_text().split())==' '.join(expected.split())
    assert help_node.evaluate('node=>node===document.activeElement')
    assert not help_node.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_newer_live_status_is_never_replaced_with_snapshot_status(shell,language):
    page=install_overview(shell,language)
    page.evaluate("""()=>{
      const status=document.querySelector('.permission-wave-status');
      status.textContent='Falhou';status.restoreCertificationStatus={status:'Falhou'};
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    status=page.locator('.permission-wave-status')
    assert status.text_content()=='Falhou'
    # The existing badge uppercases presentation, not the underlying provider value.
    assert status.inner_text()=='FALHOU'
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_unknown_provider_reason_and_no_sources_keep_original_meaning(shell,language):
    page=install_overview(shell,language,'none')
    page.evaluate("""()=>{
      tableReport.connections[0].restore_test.reason='Falhou';
      tableReport.sources=[];tableReport.counts={PASSED:0,FAILED:0,UNKNOWN:'0'};
      tableReport.ready=true;tableReport.note='Falhou';drawOverview();
    }""")
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert page.locator('.permission-operational-chain p').first.inner_text().endswith(' — Falhou')
    summary=page.locator('[data-permission-report-summary]')
    assert summary.locator('b').inner_text()==page.evaluate("t('permissionReportTable.summaryReady')")
    assert page.evaluate("t('permissionReportTable.summaryUnknown',{unknown:'0'})") not in summary.inner_text()
    assert page.evaluate("t('permissionReportTable.noSources')") in page.locator('#project-aws-permissions-content').inner_text()
    assert page.locator('#project-aws-permissions-content > p').filter(has_text='Falhou').count()==1
    assert page.evaluate('[calls.length,streams.length]')==[0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('key',['scopeNote','previewNote','originalNote','noHistory'])
def test_authored_notes_relocalize_without_touching_snapshot_or_replaying_reads(shell,initial,target,key):
    import json
    page=install_overview(shell,initial)
    raw=json.loads(Path('app/static/locales/pt-BR.json').read_text())['permissionReportTable.'+key]
    page.evaluate("""raw=>{
      const note=document.createElement('p');note.textContent=raw;note.dataset.overviewNoteTest='';
      $('#project-aws-permissions-content').prepend(note);
      RaijinAwsPermissionReportLocale.mount($('#project-aws-permissions-content'),tableReport);
    }""",raw)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('[data-overview-note-test]').inner_text()==page.evaluate(
        'key=>t("permissionReportTable."+key)',key)
    assert page.evaluate('[calls.length,streams.length]')==[0,0]
