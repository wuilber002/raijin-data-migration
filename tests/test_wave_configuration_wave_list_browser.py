"""Created dates and native expandable wave history, with lazy pagination."""
import os
import pytest
from test_wave_configuration_draft_browser import page

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def history(page):
    page.set_default_timeout(7000)
    page.evaluate('''async()=>{
      const original=api;
      window.waveCalls=[];
      window.api=async(path,options={})=>{
        if(path.endsWith('/wave-configurations'))return {items:[{id:1,mode:'import-pipeline',
          status:'HISTORICAL',parameters:{},initial_parameters:{},wave_count:3,
          data_totals:{objects:3,size_bytes:12}}]};
        if(path.includes('/wave-configurations/1/waves?')){
          waveCalls.push(path);
          if(window.failWaves)throw new Error('<img src=x onerror=alert(1)>');
          const wave={id:64,name:'wave-008',status:'COMPLETED',created_at:'2026-12-05T10:11:12Z',
            max_bytes:12,restore_days:4,restore_tier:'BULK',transfer_strategy:'AS_OBJECTS_AVAILABLE'};
          const result=path.endsWith('after_id=64')?{items:[{...wave,id:109,name:'wave-011',status:'TRANSFER_DRAINING',created_at:null}],next_after_id:null}:{items:[wave],next_after_id:64};
          if(window.delayWaves)return new Promise(resolve=>window.finishWaves=()=>resolve(result));
          return result;
        }
        return original(path,options);
      };
      await loadWaveConfigurations();
    }''')
    page.get_by_text('Visualizar parâmetros',exact=True).click()
    return page


def test_wave_history_expands_collapses_and_shows_created_date_instead_of_status(history,tmp_path):
    p=history
    group=p.locator('details[data-configuration-waves="1"]')
    title=group.locator('summary')
    target=p.locator('#configuration-waves-1')
    assert not group.evaluate('el=>el.open')
    assert p.evaluate('waveCalls.length')==0
    title.click();target.get_by_text('wave-008',exact=False).wait_for()
    expected=p.evaluate("new Date('2026-12-05T10:11:12Z').toLocaleString(raijinLocale())")
    assert 'Criada em: '+expected in target.inner_text()
    assert 'COMPLETED' not in target.inner_text()
    assert '4 dia(s) · BULK · Assim que disponível' in target.inner_text()
    title.click()
    assert not target.is_visible()
    title.click()
    assert p.evaluate('waveCalls.length')==1
    # A failed next page must not erase the first page or duplicate its items.
    p.evaluate('window.failWaves=true')
    target.get_by_role('button',name='Mais waves').click()
    target.get_by_role('alert').wait_for()
    assert 'wave-008' in target.inner_text() and target.locator('img').count()==0
    p.evaluate('window.failWaves=false')
    target.get_by_role('button',name='Mais waves').click()
    target.get_by_text('wave-011',exact=False).wait_for()
    assert target.inner_text().count('#64')==1
    assert 'Criada em: —' in target.inner_text()
    assert 'TRANSFER_DRAINING' not in target.inner_text()
    assert target.get_by_role('button').count()==0
    assert target.get_by_role('alert').count()==0
    group.screenshot(path=str(tmp_path/'expandable-wave-history.png'))


def test_reopening_during_loading_does_not_duplicate_requests_and_failure_can_retry(history):
    p=history;group=p.locator('details[data-configuration-waves="1"]');title=group.locator('summary')
    p.evaluate('window.failWaves=true')
    title.click()
    p.locator('#configuration-waves-1').get_by_role('alert').wait_for()
    p.evaluate('window.failWaves=false;window.delayWaves=true')
    p.get_by_role('button',name='Tentar novamente').click()
    p.wait_for_function('Boolean(window.finishWaves)')
    title.click();title.click()
    assert p.evaluate('waveCalls.length')==2
    p.evaluate('finishWaves()')
    p.locator('#configuration-waves-1').get_by_text('wave-008',exact=False).wait_for()
    assert p.locator('#configuration-waves-1').get_attribute('aria-busy') is None
