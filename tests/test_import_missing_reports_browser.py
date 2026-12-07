"""Real Chromium download, consent gate, revocation and abandoned drafts."""
import os
from pathlib import Path

import pytest
from test_wave_configuration_draft_browser import page

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def screen(page):
    page.set_default_timeout(7000)
    page.evaluate('''() => {
      const base=api;
      window.previewResult={objects:1284,bytes:12345,estimated_waves:3,storage_classes:[],
        missing:4,missing_examples:['missing-a'],missing_digest:'missing-v1',accepted_digest:'accepted-v1'};
      window.report={report_id:'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',missing:4,objects:1284,
        filename:'missing.csv',download_url:'/missing.csv'};
      window.api=async(url,options={})=>{
        if(url.endsWith('/missing-report')||url.endsWith('/confirm')||options.method==='DELETE'){
          calls.push({path:url,options});
          if(url.endsWith('/missing-report')&&window.delayReport)return new Promise(resolve=>window.finishReport=()=>resolve(structuredClone(report)));
          if(url.endsWith('/confirm'))return {confirmed:JSON.parse(options.body).accept_missing};
          return report;
        }
        return structuredClone(await base(url,options));
      };
      window.fetch=async()=>window.failDownload?new Response('{}',{status:503}):new Response('s3_uri,motivo\\r\\ns3://test-source/missing-a,ausente\\r\\n');
      for(const name of ['loadInventory','loadWaves','loadTasks','loadHealth','loadEvents','loadPipelineHistory'])window[name]=async()=>{};
    }''')
    shell=Path('app/static/index.html').read_text()
    offset=shell.index('function submitSelectedWaveMethod(')
    page.add_script_tag(content=shell[offset:shell.index('\n',offset)])
    start=shell.index('async function submitStorageClassFilteredImport(')
    end=shell.index('const loadSummaryWithStorageClassOptions=',start)
    page.add_script_tag(content=shell[start:end])
    page.add_script_tag(content=Path('app/static/import-missing-reports.js').read_text())
    return page


def upload(page,method='import-pipeline'):
    page.locator('#wave-creation-method').select_option(method)
    prefix='import-pipeline' if method=='import-pipeline' else 'priority-import'
    page.locator('#'+prefix+'-file').set_input_files({'name':'objects.txt','mimeType':'text/plain','buffer':b's3://test-source/found\ns3://test-source/missing-a'})
    page.locator('[data-missing-download]').wait_for()


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_missing_preview_keeps_mandatory_consent_without_duplicate_key_warning(screen,method):
    p=screen;upload(p,method)
    card=p.locator('#wave-creation-card')
    assert card.locator('.missing-import-consent').count()==1
    assert card.get_by_text('4 arquivo(s) serão excluídos desta configuração.',exact=True).is_visible()
    assert 'não foram encontrados no discovery atual' not in card.inner_text()
    assert card.locator('code').filter(has_text='missing-a').count()==0
    assert card.locator('[data-missing-download]').is_visible()
    assert card.locator('[data-missing-accept]').is_disabled()
    assert p.get_by_role('button',name='Salvar nova configuração',exact=True).is_disabled()


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_actual_download_then_explicit_consent_unlocks_creation(screen,method,tmp_path):
    p=screen;upload(p,method)
    save=p.get_by_role('button',name='Salvar nova configuração',exact=True)
    assert save.is_disabled() and p.locator('[data-missing-accept]').is_disabled()
    p.locator('.missing-import-consent').screenshot(path=str(tmp_path/'mandatory-missing-report.png'))
    with p.expect_download() as received:
        p.locator('[data-missing-download]').click()
    assert received.value.suggested_filename=='missing.csv'
    assert save.is_disabled()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    p.locator('[data-missing-accept]').uncheck()
    p.wait_for_function("document.querySelector('#wave-create-submit').disabled")
    p.locator('[data-missing-accept]').check()
    save.click()
    endpoint='prioritized-import' if method=='priority-import' else method
    p.wait_for_function("endpoint=>calls.some(c=>c.path.endsWith('/waves/'+endpoint)&&c.options.method==='POST')",arg=endpoint,timeout=5000)
    creation=p.evaluate("endpoint=>calls.find(c=>c.path.endsWith('/waves/'+endpoint)&&c.options.method==='POST')",endpoint)
    import json
    body=json.loads(creation['options']['body'])
    assert body['accept_missing'] is True and body['missing_report_id']=='aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    assert not p.evaluate("calls.some(c=>c.options.method==='DELETE')")


def test_failed_download_does_not_unlock_consent_or_creation(screen):
    p=screen;upload(p);p.evaluate('window.failDownload=true')
    p.locator('[data-missing-download]').click()
    p.get_by_text('Download não confirmado:',exact=False).wait_for()
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.get_by_role('button',name='Salvar nova configuração',exact=True).is_disabled()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/confirm'))")


def test_preview_change_and_cancel_invalidate_the_previous_download_and_consent(screen):
    p=screen;upload(p)
    with p.expect_download():p.locator('[data-missing-download]').click()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    p.evaluate("previewResult.accepted_digest='changed';previewImportPipelineFile()")
    p.wait_for_function("document.querySelector('#wave-create-submit').disabled")
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.evaluate("calls.some(c=>c.options.method==='DELETE')")
    p.get_by_role('button',name='Cancelar',exact=True).click()
    p.get_by_role('button',name='Configurar onda',exact=True).click()
    p.get_by_role('button',name='Nova configuração',exact=True).click()
    p.locator('#wave-creation-method').select_option('import-pipeline')
    assert p.locator('[data-missing-accept]').count()==0
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files.length')==0


def test_cancel_during_report_preparation_revokes_the_late_report_without_reopening_draft(screen):
    p=screen;upload(p);p.evaluate('window.delayReport=true')
    p.locator('[data-missing-download]').click()
    p.wait_for_function('Boolean(window.finishReport)')
    p.get_by_role('button',name='Cancelar',exact=True).click()
    p.evaluate('finishReport()')
    p.wait_for_function("calls.some(c=>c.options.method==='DELETE')")
    assert p.locator('[data-missing-accept]').count()==0
    assert not p.locator('#wave-configurations-modal').is_visible()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/confirm'))")
