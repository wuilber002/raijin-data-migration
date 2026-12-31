import json
from pathlib import Path

from test_wave_configuration_removal_browser import page


def test_health_alerts_and_copy(page):
    catalogs = {loc:json.loads(Path(f'app/static/locales/{loc}.json').read_text())
                for loc in ('en-US','pt-BR')}
    page.set_content("""<div id="transfer-queue"><div class="restore-operation">
        <div class="queue-panel-heading"><div class="hint"></div></div>
        <div><button class="queue-wave-link">#151</button></div></div></div>
        <div id="waves"><table><tbody><tr><td><span class="sw-name">#151: example</span></td></tr></tbody></table></div>
        <div><h2 id="wave-report-title" data-health-wave="151"></h2></div>
        <div id="wave-report-evidence" hidden></div>""")
    page.evaluate(r"""catalogs=>{
      window.lang='en-US';
      window.t=(key,args={})=>catalogs[lang][key].replace(/{{(\w+)}}/g,(_,k)=>args[k]);
      window.openModal=id=>document.querySelector(id).classList.remove('hidden');
      window.closeModal=id=>document.querySelector(id).classList.add('hidden');
      Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>window.copied=text}});
    }""",catalogs)
    page.add_script_tag(path='app/static/wave-health.js')
    page.evaluate("""()=>RaijinWaveHealth.receive({at:new Date().toISOString(),
      incidents:[{connection_id:2,aws_region:'us-east-1',source_ids:[34],last_failure_at:new Date().toISOString(),
        operation:'AssumeRole',error_code:'InvalidClientTokenId',message:'Invalid <img> token',request_id:'req1'}],
      waves:{151:{severity:'danger',incident:0,task:'POLL_RESTORE'},152:{severity:'danger',incident:0}}})""")
    assert page.locator('.wave-health-icon').count()==3
    assert '2' in page.locator('.wave-health-total').inner_text()
    page.locator('#aws-health-banner').click()
    assert not page.locator('#wave-health-modal img').count()
    page.get_by_text('Copy evidence',exact=True).click()
    assert 'Invalid <img> token' in page.evaluate('window.copied')
    page.evaluate("lang='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Autenticação AWS bloqueada' in page.locator('#aws-health-banner').text_content()
    page.evaluate("RaijinWaveHealth.receive({at:new Date().toISOString(),waves:{},incidents:[]})")
    assert not page.locator('.wave-health-icon,.wave-health-total').count()
    assert not page.locator('#aws-health-banner').is_visible()
    page.evaluate("""()=>{
      window.lang='en-US';
      window.legacy={source_id:32,job_id:104,state:'EXPIRED'};
      RaijinWaveHealth.receive({at:new Date().toISOString(),incidents:[],
        waves:{151:{severity:'danger',legacy_dispatch:legacy}}});
    }""")
    page.locator('#transfer-queue .wave-health-icon.danger').click()
    modal=page.locator('#wave-health-modal')
    assert 'expired' in modal.inner_text().lower() and 'Job #104' in modal.inner_text()
    assert not modal.get_by_text('Review transfer authorization').count()
    page.evaluate("""()=>{
      window.raijinConsoleRole='ADMIN';
      window.reviewLegacyDispatch=(grant,current,close)=>{if(current()){window.reviewed=grant;close()}};
      lang='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    modal.get_by_text('Revisar autorização de transferência').click()
    assert page.evaluate('reviewed.job_id')==104
    page.evaluate("""RaijinWaveHealth.receive({at:new Date().toISOString(),incidents:[],
        waves:{151:{severity:'danger',missing_restore:true}}})""")
    page.locator('#transfer-queue .wave-health-icon.danger').click()
    assert 'sem tarefa de restore ativa' in modal.inner_text()
    page.evaluate("lang='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'no active restore task' in modal.inner_text()
    page.evaluate("""()=>{window.retryRestoreEvidence=id=>window.rechecked=id;
      RaijinWaveHealth.receive({at:new Date().toISOString(),incidents:[],
        waves:{151:{severity:'danger',evidence_hold:true}},
        recovery:{151:{held:true,at:new Date().toISOString(),counts:{EXPIRED:2,UNVERIFIED:1},reasons:{ETAG:1}}}})}""")
    assert 'Expired: 2' in modal.inner_text() and 'mismatched ETag' in modal.inner_text()
    assert 'Expired: 2' in page.locator('#wave-report-evidence').inner_text()
    page.evaluate("lang='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Expirados: 2' in modal.inner_text() and 'ETag ausente' in modal.inner_text()
    modal.get_by_text(catalogs['pt-BR']['migrationWaveControl.evidenceAction'],exact=True).click()
    assert page.evaluate('rechecked') == 151
    page.evaluate("RaijinWaveHealth.receive({at:new Date().toISOString(),waves:{},incidents:[]})")
    assert not page.locator('.wave-health-icon,.wave-health-total').count()
