"""Admin-only dispatch decisions, including language changes and uncertain replies."""
import json
from pathlib import Path

from test_incremental_pipeline_browser import configure, page


def test_health_action_opens_exact_grant_without_writing(page):
    configure(page, 'ADMIN')
    page.evaluate("""async()=>{
      document.body.insertAdjacentHTML('beforeend',
        '<select id="migration-project-select"><option value="2">Project</option></select>'+
        '<select id="source-select"><option value="32">Pilot</option></select>');
      window.sourceListState='ready';sources.push({id:32,name:'Pilot',migration_project_id:2});
      window.showView=()=>{};window.selectSource=async()=>{};
      window.raijinSelectedProjectId='1';
      $('#migration-project-select').onchange=e=>window.raijinSelectedProjectId=e.target.value;
      window.t=key=>key;
      window.fetch=async(path,opts={})=>{
        if(opts.method==='POST')writes.push(path);
        return new Response(JSON.stringify({items:[],express_dispatch:{
          revision:1,job_id:104,source_id:32,project_id:2,state:'EXPIRED',restore_index:'READY'}}));
      };
      await reviewLegacyDispatch({source_id:32,job_id:104},()=>true,()=>{});
    }""")
    panel=page.locator('#express-dispatch')
    assert panel.is_visible() and panel.evaluate('el=>el.open')
    assert panel.locator('[data-dispatch-copy="revoke"]').is_visible()
    assert not panel.locator('[data-dispatch-copy="authorize"]').is_visible()
    assert page.evaluate('[selectedSource,raijinSelectedProjectId,writes]')==['32','2',[]]


def test_dispatch_panel(page):
    configure(page, 'ADMIN')
    panel = page.locator('#express-dispatch')
    assert not panel.is_visible()
    catalogs = {loc: json.loads(Path(f'app/static/locales/{loc}.json').read_text())
                for loc in ('pt-BR', 'en-US')}
    page.evaluate(r"""async catalogs=>{
      window.currentLocale='en-US';window.raijinLocale=()=>currentLocale;
      window.t=(key,values={})=>(catalogs[currentLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.grant={revision:0,state:'OFF',restore_index:'READY',build:'a'.repeat(40),source_id:34,project_id:2,
        size_bytes:50000000000,job_id:91,boot:'test',generation:3};
      window.ask=async()=>false;
      window.fetch=async(path,options={})=>{
        if(options.method==='POST'){
          writes.push({path,body:JSON.parse(options.body),csrf:options.headers.get('x-raijin-csrf-token'),
            type:options.headers.get('content-type')});
          if(window.dropReply)throw new Error();
          grant.state=path.endsWith('/authorize')?'AUTHORIZED':'REVOKED';grant.revision++;
          grant.expires_at='2026-12-26T15:00:00Z';
          return new Response(JSON.stringify(grant));
        }
        return new Response(JSON.stringify({items:[],express_dispatch:grant,incremental_enabled:false}));
      };
      await loadWaveConfigurations();
    }""", catalogs)
    panel.locator('summary').click()
    assert 'Job #91' in panel.inner_text()
    assert 'Transfer is not authorized' in panel.inner_text()
    authorize = panel.locator('[data-dispatch-copy="authorize"]')
    for index, en, pt in [
        ('MISSING', 'index is missing', 'está ausente'),
        ('INCOMPATIBLE', 'invalid or incompatible', 'inválido ou incompatível'),
        (None, 'Could not verify', 'Não foi possível verificar'),
    ]:
        page.evaluate("index=>{currentLocale='en-US';grant.restore_index=index;return loadWaveConfigurations()}", index)
        assert en in panel.inner_text()
        assert authorize.is_disabled() and not authorize.is_visible()
        assert not panel.locator('fieldset, input').count()
        page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert pt in panel.inner_text()
        assert page.evaluate('writes.length') == 0
    page.evaluate("grant.restore_index='READY'")
    for state, en, pt in [
        ('CONTROL_UNAVAILABLE', 'Transfer checks are unavailable', 'Verificações da transferência indisponíveis'),
        ('PREPARATION_PENDING', 'Revoke the previous preparation', 'Revogue a autorização de preparação'),
        ('MULTIPART_PENDING', 'multipart reservation', 'reserva multipart'),
        ('PREVIOUS_DISPATCH_HELD', 'before authorizing a new batch', 'antes de autorizar outro lote'),
        ('CHECKPOINT_HELD', 'could not verify the multipart checkpoint', 'não conseguiu validar o checkpoint multipart'),
        ('LIFECYCLE_HELD', 'Transfer is on hold', 'Transferência suspensa'),
        ('DELIVERY_RECORDED', 'already recorded delivery', 'já registrou a entrega'),
        ('OTHER_BATCH', 'A different batch', 'Outro lote'),
    ]:
        page.evaluate("value=>{currentLocale='en-US';grant.state=value;return loadWaveConfigurations()}", state)
        if state == 'DELIVERY_RECORDED':
            assert not panel.is_visible()
            continue
        assert en in panel.inner_text()
        assert not panel.locator('button:visible, input:visible').count()
        page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert pt in panel.inner_text()
    page.evaluate("currentLocale='en-US';grant.state='OFF';loadWaveConfigurations()")
    assert authorize.is_enabled()
    assert not panel.locator('fieldset, input').count()
    assert 'waits for safe capacity' in panel.inner_text()
    assert 'UI-ASYNC' not in panel.inner_text()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Autorizar por uma hora' in panel.inner_text()
    assert 'aguarda uma janela segura' in panel.inner_text()
    assert 'UI-ASYNC' not in panel.inner_text()
    authorize.click()
    assert page.evaluate('writes.length') == 0
    page.evaluate('window.ask=async()=>true')
    authorize.click()
    panel.get_by_text('Autorizada até', exact=False).wait_for()
    page.evaluate("grant.restore_index='MISSING';loadWaveConfigurations()")
    assert 'P0 bloqueado' in panel.inner_text() and 'Autorizada até' in panel.inner_text()
    page.evaluate("grant.state='REVOKE_ONLY';delete grant.restore_index;loadWaveConfigurations()")
    assert 'Só é possível revogar' in panel.locator('#express-dispatch-state.warning').inner_text()
    assert not panel.locator('#express-dispatch-index').is_visible()
    assert not authorize.is_visible() and panel.locator('button:visible').count() == 1
    page.evaluate("currentLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'You can only revoke' in panel.inner_text()
    page.evaluate("currentLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    panel.locator('[data-dispatch-copy="revoke"]').click()
    panel.get_by_text('Autorização revogada.', exact=False).wait_for()
    assert not authorize.is_visible()
    page.evaluate("grant.restore_index='READY';loadWaveConfigurations()")
    assert authorize.is_enabled()
    posts = page.evaluate('writes')
    assert [row['path'] for row in posts] == ['/api/express-dispatch/34/' + a for a in ('authorize','revoke')]
    assert all(row['csrf'] == 'csrf-removal-test' for row in posts)
    assert all(row['type'] == 'application/json' for row in posts)
    grant = dict(build='a'*40, confirm=True, job_id=91)
    assert posts[0]['body'] == dict(**grant, revision=0, generation=3, boot='test')
    assert posts[1]['body'] == dict(**grant, revision=1)
    page.evaluate("grant.handover_wave_id=149;loadWaveConfigurations()")
    migrate = panel.locator('[data-dispatch-copy="handover"]')
    migrate.click()
    assert page.evaluate('writes.at(-1).path') == '/api/express-dispatch/34/handover'
    assert page.evaluate('writes.at(-1).body') == dict(**grant, revision=2, generation=3, boot='test', wave_id=149)
    page.evaluate('window.dropReply=true')
    authorize.click()
    panel.get_by_text('Não foi possível confirmar a decisão.', exact=False).wait_for()
    assert authorize.is_disabled()
    page.evaluate("raijinConsoleRole='OPERATOR';loadWaveConfigurations()")
    assert not panel.is_visible()
    page.evaluate("raijinConsoleRole='ADMIN';grant.source_id=35;loadWaveConfigurations()")
    assert not panel.is_visible()
