"""Tier displays remain readable before catalog loading succeeds or fails."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_pending_tiers(page, mode):
    html = Path('app/static/index.html').read_text()
    page.evaluate("""mode=>{
      window.originalTierTranslator=window.t;window.t=key=>key;
      window.raijinI18nReady=new Promise((resolve,reject)=>{
        window.finishTierCatalog=()=>{window.t=originalTierTranslator;resolve()};
        window.failTierCatalog=()=>reject(Error('Catalog unavailable'));
      });
      window.selectedWave=64;window.reads=0;
      window.tierPayload=mode==='empty'?{wave_id:64,objects:0,storage_tiers:[]}:
        mode==='missing'?{wave_id:64,objects:2}:
        {wave_id:64,objects:2,storage_tiers:[
          {storage_class:'UNKNOWN',objects:1,bytes:0,transferred_objects:0,transferred_bytes:0},
          {storage_class:'GLACIER',objects:1,bytes:1234567890,transferred_objects:1,transferred_bytes:1234567890}]};
      window.report=async()=>{reads++;return tierPayload};
    }""",mode)
    for name in ['fmt','bytes']:
        line=next(line for line in html.splitlines() if line.startswith('const '+name+' ='))
        page.add_script_tag(content=line.replace('const '+name+' =','window.'+name+' =',1))
    for asset in ['s3-tier-icon.js','s3-tier-chart.js','wave-report-tiers.js']:
        page.add_script_tag(path='app/static/'+asset)


@pytest.mark.parametrize('view', ['report','queued'])
@pytest.mark.parametrize('mode', ['empty','missing','valid'])
@pytest.mark.parametrize('result', ['resolve','reject'])
def test_tier_fallbacks_keep_state_and_do_not_read_again(shell, view, mode, result):
    page=shell
    install_pending_tiers(page,mode)
    if view=='report':
        page.evaluate("""async()=>{
          document.querySelector('#wave-report-modal').classList.remove('hidden');
          await report(64);
        }""")
        root=page.locator('#wave-report-content .wave-tiers')
    else:
        page.evaluate("""()=>{
          document.querySelector('#wave-restore-modal').classList.remove('hidden');
          raijinRestoreTierProgress(document.querySelector('#queued-restore-report'),tierPayload);
        }""")
        root=page.locator('#queued-restore-report .wave-tiers')
    initial=root.text_content()
    assert 's3TierChart.' not in initial and 'queuedRestore.' not in initial
    if mode=='empty':
        assert 'No files in this wave.' in initial
    elif mode=='missing':
        assert ('No tier totals in this report version.' if view=='report' else
                'Transfer progress by tier is unavailable.') in initial
    else:
        assert 'Unknown' in initial
    if view=='report' and mode=='valid':
        root.locator('select').select_option('bytes')
        root.locator('select').focus()
    page.evaluate("""()=>{
      window.originalTierRoot=document.querySelector('.wave-tiers');
      window.tierBefore=JSON.stringify(tierPayload);
    }""")
    page.evaluate('()=>'+('finishTierCatalog()' if result=='resolve' else 'failTierCatalog()'))
    assert root.evaluate('(node)=>node===originalTierRoot')
    text=root.text_content()
    assert 's3TierChart.' not in text and 'queuedRestore.' not in text
    if result=='resolve':
        if mode=='empty':
            key='s3TierChart.empty' if view=='report' else 'queuedRestore.emptyTiers'
            assert page.evaluate('key=>t(key)',key) in text
        elif mode=='missing':
            key='s3TierChart.missingTotals' if view=='report' else 'queuedRestore.missingTiers'
            assert page.evaluate('key=>t(key)',key) in text
        else:
            assert page.evaluate("t('s3TierChart.unknown')") in text
    if view=='report' and mode=='valid':
        assert root.locator('select').input_value()=='bytes'
        assert root.locator('select').evaluate('(node)=>node===document.activeElement')
        assert root.locator('select option').all_text_contents()==(
            page.evaluate("()=>['percentage','files','size'].map(key=>t('s3TierChart.'+key))")
            if result=='resolve' else ['Percentage','Files','Size'])
    assert page.evaluate('JSON.stringify(tierPayload)===tierBefore')
    assert page.evaluate('reads')==(1 if view=='report' else 0)


def test_missing_translation_function_uses_readable_defaults(shell):
    page=shell
    install_pending_tiers(page,'empty')
    page.evaluate("""async()=>{
      delete window.t;
      document.querySelector('#wave-report-modal').classList.remove('hidden');
      await report(64);
    }""")
    assert 'No files in this wave.' in page.locator('.wave-tiers').inner_text()
