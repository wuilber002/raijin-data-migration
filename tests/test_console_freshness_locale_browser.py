"""Freshness metadata stays readable without catalogs and never starts reads."""
import os
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')

MODES=['available','stale','preparing','builder-failed','no-stamp','unavailable']


def install_metadata_indicator(page,mode,*,pending=False,scope='project-waves'):
    page.evaluate("""({mode,pending,scope})=>{
      if(pending){
        window.actualFreshnessTranslator=window.t;window.t=key=>key;
        window.raijinI18nReady=new Promise((resolve,reject)=>{
          window.finishFreshnessCatalog=()=>{window.t=actualFreshnessTranslator;resolve()};
          window.failFreshnessCatalog=()=>reject(Error('Catalog unavailable'));
        });
      }
      window.metadataReads=0;window.api=()=>{metadataReads++;throw Error('Unexpected metadata read')};
      window.freshnessModel={availability:'AVAILABLE',computed_at:'2026-12-25T12:00:00Z',
        sampled_at:'2026-12-25T11:59:00Z',version:'9007199254740993'};
      if(mode==='stale')freshnessModel.availability='STALE';
      if(mode==='preparing')freshnessModel.availability='PREPARING';
      if(mode==='builder-failed')freshnessModel.reason_codes=['PANEL_BUILD_ERROR'];
      if(mode==='no-stamp')freshnessModel.computed_at=null;
      if(mode==='unavailable')freshnessModel.availability='UNKNOWN';
      window.freshnessScope=scope;
      const node=document.createElement('span');node.id='locale-freshness-indicator';
      document.body.prepend(node);
      window.freshnessBefore=JSON.stringify(freshnessModel);
    }""",{'mode':mode,'pending':pending,'scope':scope})
    page.add_script_tag(path='app/static/console-freshness.js')
    page.evaluate("RaijinFreshness.update(document.querySelector('#locale-freshness-indicator'),freshnessModel,freshnessScope)")


def indicator_text(node):
    return node.get_attribute('aria-label') if node.get_attribute('role')=='img' else node.text_content()


@pytest.mark.parametrize('mode',MODES)
@pytest.mark.parametrize('result',['resolve','reject'])
def test_freshness_fallbacks_and_catalog_failure_keep_metadata(shell,mode,result):
    page=shell
    install_metadata_indicator(page,mode,pending=True)
    node=page.locator('#locale-freshness-indicator')
    assert 'freshness.' not in indicator_text(node)
    assert '9007199254740993' in indicator_text(node)
    assert indicator_text(node).startswith('Project waves:')
    page.evaluate('()=>'+('finishFreshnessCatalog()' if result=='resolve' else 'failFreshnessCatalog()'))
    expected=page.evaluate("t('freshness.project-waves')") if result=='resolve' else 'Project waves'
    assert indicator_text(node).startswith(expected+':')
    assert 'freshness.' not in indicator_text(node)
    assert node.get_attribute('role')==('img' if mode=='available' else 'status')
    assert page.evaluate('metadataReads===0&&JSON.stringify(freshnessModel)===freshnessBefore')


@pytest.mark.parametrize('mode',MODES)
@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_freshness_known_states_relocalize_without_changing_truth(shell,mode,initial,target):
    page=shell
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_metadata_indicator(page,mode)
    node=page.locator('#locale-freshness-indicator')
    page.evaluate("window.originalFreshness=document.querySelector('#locale-freshness-indicator')")
    if mode=='available':
        node.focus()
        page.locator('#raijin-context-tooltip').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert node.evaluate('(node)=>node===originalFreshness')
    assert '9007199254740993' in indicator_text(node)
    assert indicator_text(node).startswith(page.evaluate("t('freshness.project-waves')")+':')
    if mode=='available':
        assert node.evaluate('(node)=>node===document.activeElement')
        assert page.evaluate("t('freshness.computed',{date:new Date(freshnessModel.computed_at).toLocaleString(raijinLocale())})") in indicator_text(node)
    else:
        key={'stale':'stale','preparing':'preparing','builder-failed':'failed','no-stamp':'unknown','unavailable':'unavailable'}[mode]
        assert page.evaluate("key=>t('freshness.'+key)",key) in indicator_text(node)
        assert 'warning' in node.get_attribute('class').split()
    assert page.evaluate('metadataReads===0&&JSON.stringify(freshnessModel)===freshnessBefore')


@pytest.mark.parametrize('scope',['unknown-scope','constructor','__proto__'])
def test_unknown_scope_and_missing_translator_do_not_leak_catalog_keys(shell,scope):
    page=shell
    install_metadata_indicator(page,'available',pending=True,scope=scope)
    page.evaluate("""()=>{
      delete window.t;
      RaijinFreshness.update(document.querySelector('#locale-freshness-indicator'),freshnessModel,freshnessScope);
    }""")
    text=indicator_text(page.locator('#locale-freshness-indicator'))
    assert text.startswith(scope+':') and 'freshness.' not in text
    assert page.evaluate('metadataReads')==0
