"""Review, explicit authorization and revocation in the wave modal."""
import json
from pathlib import Path

import pytest

from test_incremental_pipeline_browser import configure, page


@pytest.mark.parametrize('resume', [None, 45, 'conflict', 'inventory'])
def test_preparation_panel(page, resume):
    configure(page, 'ADMIN')
    page.evaluate('value=>window.resume=value', resume)
    catalogs = {loc: json.loads(Path(f'app/static/locales/{loc}.json').read_text())
                for loc in ('pt-BR', 'en-US')}
    page.evaluate(r"""async catalogs=>{
      window.currentLocale='en-US';window.raijinLocale=()=>currentLocale;
      window.t=(key,values={})=>(catalogs[currentLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.grant={enabled:false,revision:0,state:'OFF',build:'a'.repeat(40)};
      window.fetch=async(path,options={})=>{
        if(options.method==='POST'){
          writes.push({path,body:JSON.parse(options.body),csrf:options.headers.get('x-raijin-csrf-token')});
          if(path.endsWith('/review') && resume==='conflict')return new Response(JSON.stringify({
            local_checks_passed:false,reason:'DESTINATION_CONFLICT'}));
          if(path.endsWith('/review'))return new Response(JSON.stringify({local_checks_passed:true,
            project_id:2,source_id:34,size_bytes:150,candidate_fingerprint:'f'.repeat(64),resume_job:resume===45?45:null}));
          grant.state=path.endsWith('/authorize')?'AUTHORIZED':'OFF';grant.revision++;
          grant.expires_at='2026-12-26T15:00:00Z';
          return new Response(JSON.stringify(grant));
        }
        return new Response(JSON.stringify({items:[],express_control:grant,incremental_enabled:false}));
      };
      await loadWaveConfigurations();
    }""", catalogs)
    panel = page.locator('#express-preparation')
    panel.locator('summary').click()
    assert 'Observation only' in panel.inner_text()
    authorize = panel.locator('[data-prep-copy="authorize"]')
    assert not authorize.is_visible()
    page.evaluate("grant.enabled=true;grant.state='DISPATCH_PENDING';loadWaveConfigurations()")
    assert 'Revoke the previous transfer authorization' in panel.inner_text()
    assert not authorize.is_visible() and not panel.locator('button:visible').count()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Revogue a autorização de transferência anterior' in panel.inner_text()
    for state, revocable, pt, en in [
        ('MULTIPART_PENDING', False, 'reserva multipart', 'multipart reservation'),
        ('MULTIPART_HELD', True, 'reserva multipart', 'multipart reservation'),
        ('PREVIOUS_DISPATCH_HELD', False, 'antes de preparar outro arquivo', 'before preparing another file'),
        ('CONTROL_UNAVAILABLE', False, 'Verificações da preparação indisponíveis', 'Preparation checks are unavailable'),
    ]:
        page.evaluate("state=>{currentLocale='pt-BR';grant.state=state;return loadWaveConfigurations()}", state)
        warning = panel.locator('#express-prep-state.warning')
        assert pt in warning.inner_text()
        assert not panel.locator('input:visible').count()
        assert panel.locator('button:visible').count() == int(revocable)
        assert panel.locator('[data-prep-copy="revoke"]').is_visible() == revocable
        page.evaluate("currentLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert en in warning.inner_text()
        assert not authorize.is_visible() and not page.evaluate('writes.length')
    page.evaluate("currentLocale='en-US';grant.state='OFF';loadWaveConfigurations()")
    assert authorize.is_disabled()
    selector = panel.locator('#express-selection')
    assert selector.input_value() == 'INVENTORY'
    key = panel.locator('#express-inventory-key')
    upload = panel.locator('#express-proposal')
    if resume == 'inventory':
        assert key.is_visible() and not upload.is_visible() and 'Exact S3 key' in panel.inner_text()
        key.fill('shared/folder/%20 +.bin')
        panel.locator('[data-prep-copy="review"]').click()
        page.wait_for_function("document.querySelector('[data-prep-copy=authorize]').disabled===false")
        key.fill('shared/folder/%20 +.bin.bak')
        assert authorize.is_disabled()
        assert page.evaluate('writes.pop().body') == dict(inventory_key='shared/folder/%20 +.bin')
        resume = None
    else:
        selector.select_option('PREFIX' if resume else 'EXACT_KEY')
        assert not key.is_visible()
        upload.set_input_files(dict(name='proposal.json', mimeType='application/json', buffer=b'{}'))
    inventory = key.is_visible()
    panel.locator('[data-prep-copy="review"]').click()
    if resume == 'conflict':
        warning = panel.locator('#express-prep-result.warning')
        warning.wait_for()
        assert 'same OCI object' in warning.inner_text() and authorize.is_disabled()
        page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'mesmo objeto no OCI' in warning.inner_text() and authorize.is_disabled()
        assert len(page.evaluate('writes')) == 1
        return
    page.wait_for_function("document.querySelector('[data-prep-copy=authorize]').disabled===false")
    assert ('Local check passed' if not resume else 'discovery #45') in panel.inner_text()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert ('Verificação local aprovada' if not resume else 'checkpoint salvo') in panel.inner_text()
    page.evaluate("window.ask=async message=>{window.lastPrompt=message;return false}")
    authorize.click()
    page.wait_for_function("!!window.lastPrompt")
    if resume:
        assert 'Retomar o discovery #45' in page.evaluate('lastPrompt')
    else:
        assert selector.locator('option:checked').inner_text() == (
            'Arquivo do inventário' if inventory else 'Arquivo exato (JSON)')
        assert 'apenas do arquivo verificado' in page.evaluate('lastPrompt')
    assert len(page.evaluate('writes')) == 1
    page.evaluate("window.ask=async()=>true")
    authorize.click()
    panel.get_by_text('Preparação autorizada até', exact=False).wait_for()
    page.evaluate("grant.state='REVOKE_ONLY';loadWaveConfigurations()")
    assert 'Só é possível revogar' in panel.locator('#express-prep-state.warning').inner_text()
    assert not authorize.is_visible() and panel.locator('button:visible').count() == 1
    page.evaluate("currentLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'You can only revoke' in panel.inner_text()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    panel.locator('[data-prep-copy="revoke"]').click()
    panel.get_by_text('Nenhuma preparação autorizada.').wait_for()
    posts = page.evaluate('writes')
    assert [row['path'].split('/')[-1] for row in posts] == ['review', 'authorize', 'revoke']
    assert all(row['csrf'] == 'csrf-removal-test' for row in posts)
    assert posts[1]['body']['fingerprint'] == 'f'*64
    if inventory:
        assert posts[0]['body'] == dict(inventory_key='shared/folder/%20 +.bin.bak')
        assert posts[1]['body']['inventory_key'] == posts[0]['body']['inventory_key']
        assert 'proposal' not in posts[1]['body'] and not key.input_value()
    else:
        assert posts[0]['body']['selection'] == posts[1]['body']['selection'] == ('PREFIX' if resume else 'EXACT_KEY')
    assert posts[1]['body'].get('resume_job') == resume
    assert posts[2]['body'] == dict(confirm=True, build='a'*40, revision=1)
    page.evaluate("raijinConsoleRole='OPERATOR';loadWaveConfigurations()")
    assert not panel.is_visible()
