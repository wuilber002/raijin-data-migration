"""Legacy inline evidence localizes labels, never provider values or identities."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def legacy(shell):
    page = shell
    html = Path('app/static/index.html').read_text()
    page.evaluate("""() => {
      window.selectedWave=64;window.reads=[];
      window.payload={wave_id:64,transfer_failure_evidence:[{objects:1234,
        sample_queue_item_ids:['9007199254740993','<img id="queue-injection">'],
        evidence:{message:'Carregando…',aws:{operation:'HeadObject',http_status:200,
          error_code:'AccessDenied',source_bucket:'Salvar',
          provider_message:'<img id="provider-injection" src=x>',
          request_id:'private-9007199254740993',object_key_sha256:'abcd'.repeat(16)}}}]};
      window.report=async id=>{
        reads.push(id);
        document.querySelector('#wave-report-content').innerHTML=
          '<details class="wave-error-history" open><summary>Existing history</summary></details>';
        return payload;
      };
      document.querySelector('#wave-report-modal').classList.remove('hidden');
    }""")
    formatter = next(line for line in html.splitlines() if line.startswith('const fmt ='))
    page.add_script_tag(content=formatter.replace('const fmt =','window.fmt =',1))
    start = html.index('  // Failure evidence is deliberately loaded from the durable wave report,')
    page.add_script_tag(content=html[start:html.index('</script>',start)])
    page.evaluate('report(64)')
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('width', [390,1440])
def test_legacy_fields_keep_provider_text_exact_and_fit_the_dialog(legacy, initial, target, width):
    page = legacy
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    root = page.locator('.transfer-failure-evidence')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveFailureEvidence.title')")
    fields = root.locator('dd').all_text_contents()
    assert fields == ['HeadObject','200','AccessDenied','Salvar',
                      '<img id="provider-injection" src=x>','private-9007199254740993','abcd'*16]
    before = page.evaluate('JSON.stringify(payload)')
    history = page.locator('.wave-error-history > summary')
    history.focus()
    page.evaluate("""()=>{window.retainedEvidenceNodes=[
      document.querySelector('.transfer-failure-evidence'),
      document.querySelector('.transfer-failure-evidence dl'),
      document.querySelector('.transfer-failure-evidence dd')]}""")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert page.evaluate("""()=>retainedEvidenceNodes.every((node,index)=>node===[
      document.querySelector('.transfer-failure-evidence'),
      document.querySelector('.transfer-failure-evidence dl'),
      document.querySelector('.transfer-failure-evidence dd')][index])""")
    assert history.evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveFailureEvidence.title')")
    assert root.locator('dt').all_text_contents() == page.evaluate("""()=>
      ['operation','http','code','bucket','providerMessage','requestId','keyHash']
        .map(key=>t('waveFailureEvidence.'+key))""")
    assert root.locator('dd').all_text_contents() == fields
    assert root.locator('p').nth(1).inner_text() == 'Carregando…'
    assert root.locator('b').inner_text() == ('1,234' if target == 'en' else '1.234')
    assert '9007199254740993' in root.locator('p').first.inner_text()
    assert '<img id="queue-injection">' in root.locator('p').first.inner_text()
    assert page.locator('#queue-injection,#provider-injection').count() == 0
    assert page.evaluate('JSON.stringify(payload)') == before
    assert page.evaluate('reads') == [64]
    assert root.evaluate('(node)=>node.scrollWidth<=node.clientWidth+1')


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('structured', [False,True])
def test_legacy_missing_details_and_message_use_live_fallbacks(legacy, initial, target, structured):
    page = legacy
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("""structured=>{
      payload.transfer_failure_evidence[0].evidence=structured?{aws:{http_status:0}}:{};
      return report(64);
    }""",structured)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    root = page.locator('.transfer-failure-evidence')
    assert root.locator('p').nth(1).inner_text() == page.evaluate("t('waveFailureEvidence.permanent')")
    if structured:
        assert root.locator('dd').all_text_contents() == ['0']
        assert root.locator('p.hint').count() == 0
    else:
        assert root.locator('p.hint').inner_text() == page.evaluate("t('waveFailureEvidence.legacy')")
    assert page.evaluate('reads') == [64,64]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_replaced_legacy_sections_do_not_reappear_or_trigger_reads(legacy, initial, target):
    page = legacy
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate('payload.transfer_failure_evidence=[];report(64)')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert page.locator('.transfer-failure-evidence').count() == 0
    assert page.evaluate('reads') == [64,64]
