"""Real early-loaded guard; late host proof, expired auth, reload and outages."""
import json
import os
from pathlib import Path

import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
REVISION='b'*40
REQUEST='a'*32


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    script=Path('app/static/update-session.js').read_text()
    stub='''
      window.calls=[];window.offline=false;window.authStatus=401;
      window.proof={request_id:'REQUEST',expected_revision:'REVISION',revision:'REVISION',state:'VERIFYING',ready:false,safe_to_login:false,progress:90};
      window.fetch=async(input,options={})=>{
        const path=new URL(input,location.href).pathname;calls.push({path,method:options.method||'GET',at:Date.now()});
        sessionStorage.setItem('observed-update-calls',JSON.stringify(calls));
        if(path==='/api/slow')return new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>{window.aborted=true;reject(new DOMException('aborted','AbortError'))}));
        if(path==='/api/update-readiness'){
          if(offline)throw new TypeError('Failed to fetch');
          if(window.holdReadiness)return new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>reject(new DOMException('aborted','AbortError'))));
          return new Response(window.badReadinessJson?'{':JSON.stringify(proof),{status:window.readinessStatus||200});
        }
        if(path==='/api/admin/updates/checkpoints')return new Response(JSON.stringify(window.checkpoints||{}),{status:window.checkpointStatus||200});
        if(path==='/api/admin/updates/backup-progress')return new Response(JSON.stringify(window.backupProgress||{}),{status:window.backupStatus||200});
        if(path==='/api/auth/me')return new Response('{}',{status:authStatus});
        return new Response('{}',{status:200});
      };
      window.EventSource=class {static OPEN=1;static CLOSED=2;static CONNECTING=0;constructor(url){this.url=url;this.readyState=1;calls.push({sse:url})}close(){this.closed=true;this.readyState=2}addEventListener(){}};
    '''.replace('REVISION',REVISION).replace('REQUEST',REQUEST)
    with playwright.sync_playwright() as tool:
        browser=tool.chromium.launch(headless=True,args=['--no-sandbox'])
        current=browser.new_page(viewport={'width':1280,'height':900})
        def route(request):
            path=request.request.url.split('?',1)[0]
            if path.endswith('/static/update-session.js'):
                request.fulfill(body=script,content_type='text/javascript; charset=utf-8')
            elif path.endswith('/login'):
                request.fulfill(body='<h1>Entrar</h1>',content_type='text/html; charset=utf-8')
            else:
                request.fulfill(body='<html><head><meta charset="utf-8"><script>'+stub+'</script><script src="/static/update-session.js"></script></head><body><main id="panel"><button id="action">Operar</button></main></body></html>',content_type='text/html; charset=utf-8')
        current.route('http://console.test/**',route)
        current.goto('http://console.test/')
        current.clock.install()
        yield current
        browser.close()


def begin(page):
    page.evaluate('''value=>raijinUpdateSession.begin(value)''',{'request_id':REQUEST,'revision':REVISION})
    page.locator('#raijin-update-session').wait_for()


def test_diagnostic_link_remains_accessible_without_unlocking_operational_requests(page):
    begin(page)
    link = page.locator('#raijin-update-session a[href="/diagnostics"]')
    assert link.is_visible() and link.get_attribute('target') == '_blank'
    assert 'noopener' in link.get_attribute('rel')
    assert link.locator('xpath=..').get_attribute('class') == 'update-actions'
    assert page.locator('.update-actions button[data-update-cancel]').count() == 1
    assert page.evaluate('raijinUpdateSession.active()')
    assert page.evaluate("fetch('/api/sources').then(()=>false,error=>error.name==='AbortError')")
    assert page.evaluate("fetch('/api/admin/diagnostic-bundle').then(()=>true,()=>false)")
    assert page.evaluate("fetch('/api/admin/application-logs',{method:'POST'}).then(()=>true,()=>false)")
    assert page.evaluate("fetch('/api/admin/diagnostic-bundle/extra').then(()=>false,error=>error.name==='AbortError')")


def tick(page):
    before=page.evaluate("calls.filter(call=>call.path==='/api/update-readiness').length")
    page.clock.fast_forward(3100)
    page.wait_for_function("before=>location.pathname==='/login'||(window.calls||[]).filter(call=>call.path==='/api/update-readiness').length>before",arg=before)


def test_update_progress_switches_locale_without_restarting_or_repolling(page):
    static = Path('app/static')
    page.add_script_tag(content=(static / 'vendor/i18next-26.0.0.min.js').read_text())
    page.evaluate("""catalogs=>{
      window.i18nextHttpBackend={type:'backend',init(){},read(lang,ns,done){done(null,catalogs[lang])}};
      proof.state='VALIDATING';
      proof.detail_times={VALIDATE_FETCH:{outcome:'SUCCEEDED'},VALIDATE_REFERENCE:{outcome:'RUNNING'}};
    }""", {lang: json.loads((static / f'locales/{lang}.json').read_text()) for lang in ('en-US','pt-BR')})
    page.add_script_tag(content=(static / 'i18n.js').read_text())
    page.evaluate("setLanguage('en')")
    begin(page)
    modal=page.locator('#raijin-update-session')
    panel=modal.locator('aside')
    panel.get_by_text('Update validation').wait_for(timeout=4000)
    assert 'Fetch revision' in panel.inner_text() and 'Completed' in panel.inner_text()
    assert 'Validate authorization' in panel.inner_text()
    assert modal.locator('progress').get_attribute('aria-label')=='Update progress'
    assert panel.get_attribute('aria-label')=='Current step details'
    assert 'Diagnostics / send logs via PAR' in modal.inner_text()
    page.evaluate("""()=>{
      proof.state='DRAINING';proof.detail_times={};
      window.checkpoints={request_id:proof.request_id,observed_at:new Date().toISOString(),
        workers:[{component:'raiju',state:'HELD'}]};
    }""")
    tick(page)
    assert 'Worker checkpoints' in panel.inner_text()
    assert 'Held means' in panel.inner_text()
    assert panel.locator('.checkpoint-columns span').all_inner_texts()==['Item','Data','Time']
    page.evaluate("""()=>{
      proof.state='BACKING_UP';
      window.backupProgress={request_id:proof.request_id,observed_at:new Date().toISOString(),
        backup:{state:'PREPARING'},current_copy_bytes:Math.floor(12.1*1024**3),
        dump_size:{size_bytes:Math.floor(6.6*1024**3),complete:false},
        stages:['space','dump','catalog','upload-verify','finalize'].map((key,i)=>({
          id:'backup-'+key,state:['SUCCEEDED','RUNNING'][i]||'PENDING'}))};
    }""")
    tick(page)
    assert panel.locator('.step-status').all_inner_texts()==['Completed','In progress','Waiting','Waiting','Waiting']
    assert '6.6 GiB so far' in panel.inner_text()
    assert 'Preparing the dump and checking the file' in panel.inner_text()
    assert '12.1 GiB processed in the current table (not the dump size)' in panel.inner_text()
    before=page.evaluate('calls.length')
    page.evaluate("setLanguage('pt')")
    assert '6,6 GiB até agora' in panel.inner_text()
    assert '12,1 GiB processados na tabela atual' in panel.inner_text()
    assert 'Concluído' in panel.inner_text()
    assert 'Cancelar atualização' in modal.inner_text()
    page.evaluate("setLanguage('en')")
    assert '6.6 GiB so far' in panel.inner_text()
    assert page.evaluate('calls.length')==before
    page.evaluate("proof.state='DEPLOYING';proof.detail_code='BUILD_IMAGE'")
    tick(page)
    assert 'Building the image for this revision.' in panel.inner_text()
    assert 'Migrate database' in panel.inner_text()
    page.evaluate("proof.state='RESTARTING';proof.detail_code='RESTART'")
    tick(page)
    assert 'Platform restart' in panel.inner_text()
    page.evaluate("""()=>{
      proof.state='VERIFYING';proof.detail_code='VALIDATE';
      proof.runtime_progress={steps:[{id:'heartbeat:raiju',state:'SUCCEEDED'}]};
      proof.readiness_checks=[{id:'heartbeat:raiju',state:'CONFIRMED',elapsed_ms:1234}];
    }""")
    tick(page)
    assert 'Confirm Raiju' in panel.inner_text()
    assert 'Raiju availability' in panel.inner_text() and '1,234 ms' in panel.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Disponibilidade Raiju' in panel.inner_text() and '1.234 ms' in panel.inner_text()
    assert page.locator('#panel').evaluate('n=>n.inert')


def test_checkpoint_panel_shows_confirmed_workers_and_rate_limits_advisory_requests(page):
    page.evaluate("""() => { proof.state='DRAINING'; proof.progress=15;
      window.checkpoints={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        blockers:[{category:'task',id:14103,wave:154,expired:true}],workers:[
        {component:'raikou-shin',state:'HELD'},{component:'raikou-sei',state:'WORKING'}]}; }""")
    begin(page)
    panel=page.locator('.checkpoint-panel')
    panel.get_by_text('Retido',exact=True).wait_for()
    assert 'Ocupado' in panel.inner_text()
    assert 'Tarefa #14103 · Wave #154 · Reserva vencida' in panel.inner_text()
    assert panel.get_by_text('Retido',exact=True).evaluate('el=>getComputedStyle(el).color')=='rgb(134, 239, 172)'
    assert panel.get_by_text('Ocupado',exact=True).evaluate('el=>getComputedStyle(el).color')=='rgb(253, 224, 71)'
    assert 'Sem dados' in panel.inner_text()
    assert 'desde que a tela observou' in panel.locator('[data-checkpoint-list] li').first.locator('span').last.get_attribute('aria-description')
    controls=panel.locator('button.checkpoint-info')
    assert controls.count()==6
    assert 'planejamento' in controls.nth(0).get_attribute('aria-label')
    assert 'restores' in controls.nth(1).get_attribute('aria-label')
    controls.nth(0).click()
    assert controls.nth(0).get_attribute('aria-expanded')=='true'
    assert panel.locator('.checkpoint-description').nth(0).is_visible()
    tick(page)
    assert panel.locator('.checkpoint-description').nth(0).is_visible()
    assert controls.nth(0).get_attribute('aria-expanded')=='true'
    controls.nth(0).click()
    assert not panel.locator('.checkpoint-description').nth(0).is_visible()
    for _ in range(2): tick(page)
    timestamps=page.evaluate("calls.filter(c=>c.path==='/api/admin/updates/checkpoints').map(c=>c.at)")
    assert all(later-earlier>=10000 for earlier,later in zip(timestamps,timestamps[1:]))
    page.evaluate('offline=true');tick(page)
    assert 'Sem dados' in panel.inner_text()


def test_checkpoint_switches_to_correlated_backup_progress_and_places_icon_first(page):
    page.evaluate("""() => { proof.state='DRAINING'; proof.progress=15;
      window.checkpoints={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),workers:[
        {component:'raikou-shin',state:'WORKING'}]}; }""")
    begin(page)
    row=page.locator('[data-checkpoint-list] li').first
    row.get_by_text('Ocupado',exact=True).wait_for()
    assert row.locator('.checkpoint-worker-name').inner_text().startswith('ⓘ Raikō::Shin')
    page.evaluate("""() => {proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        backup:{state:'PREPARING',started_at:new Date().toISOString(),size_bytes:null},current_copy_bytes:1048576};}""")
    tick(page)
    panel=page.locator('.checkpoint-panel')
    panel.get_by_text('Backup PostgreSQL',exact=True).wait_for()
    page.wait_for_function("document.querySelector('[data-step-details]').textContent.includes('1,0 MiB processados na tabela atual')")
    assert not row.is_visible()
    assert page.evaluate("calls.filter(c=>c.path==='/api/admin/updates/backup-progress').length") == 1


@pytest.mark.parametrize('state,title', [('VALIDATING','Validação da atualização'),
    ('DEPLOYING','Instalação da revisão'),('RESTARTING','Reinício da plataforma'),
    ('VERIFYING','Validação da plataforma')])
def test_update_side_panel_tracks_current_phase(page,state,title):
    page.evaluate('s=>{proof.state=s}',state)
    begin(page)
    page.locator('[data-step-title]').get_by_text(title,exact=True).wait_for()
    assert not page.locator('[data-checkpoint-list]').is_visible()


def test_update_sidebar_width_and_narrow_layout(page):
    page.evaluate("proof.state='BACKING_UP'")
    begin(page)
    page.locator('.checkpoint-panel').wait_for()
    for width in (1280, 993, 768, 390):
        page.set_viewport_size({'width':width, 'height':800})
        panel=page.locator('.checkpoint-panel').bounding_box()
        main=page.locator('.checkpoint-main').bounding_box()
        if width > 900:
            assert panel['width'] == 420
            assert panel['x'] > main['x'] + main['width']
        else:
            assert panel['y'] > main['y'] + main['height']
            assert panel['width'] == main['width']
        assert page.locator('#raijin-update-session > div').evaluate(
            'el => el.scrollWidth <= el.clientWidth && el.getBoundingClientRect().right <= innerWidth')


def test_backup_progress_updates_and_does_not_retain_old_phase(page):
    page.evaluate("""() => {proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),backup:{state:'UPLOADING',started_at:new Date().toISOString()}};}""")
    begin(page)
    page.get_by_text('Enviando ao OCI',exact=False).wait_for()
    page.evaluate("backupProgress.backup.state='VERIFYING'")
    for _ in range(4):tick(page)
    page.get_by_text('Verificando objeto no OCI',exact=False).wait_for()
    page.evaluate("proof.state='DEPLOYING';proof.detail_code='BUILD_IMAGE';proof.progress=55")
    tick(page)
    page.get_by_text('Construindo a imagem da revisão.',exact=True).wait_for()
    assert page.get_by_text('Verificando objeto no OCI',exact=False).count()==0


@pytest.mark.parametrize('size,expected', [(0,'0 B'),(1023,'1023 B'),(1024,'1,0 KiB'),
    (1024**2,'1,0 MiB'),(17191*1024**2,'16,8 GiB'),(1024**4,'1,0 TiB'),(1024**5,'1,0 PiB')])
def test_backup_size_uses_appropriate_binary_unit(page,size,expected):
    page.evaluate('''size=>{proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        backup:{state:'PREPARING',started_at:new Date().toISOString(),size_bytes:size},current_copy_bytes:size};}''',size)
    begin(page)
    panel=page.locator('[data-step-details]')
    panel.get_by_text(f'{expected} processados na tabela atual',exact=False).wait_for()
    assert f'{expected} verificados' in panel.inner_text()
    assert '(não é o tamanho do dump)' in panel.inner_text()


def test_update_steps_show_completed_and_live_durations_without_guessing_missing_steps(page):
    page.evaluate('''()=>{const now=Date.now();proof.state='BACKING_UP';proof.progress=35;
      proof.step_times={'0':{started_at:new Date(now-120000).toISOString(),finished_at:new Date(now-60000).toISOString()},
        '2':{started_at:new Date(now-5000).toISOString(),finished_at:null}};}''')
    begin(page)
    steps=page.locator('[data-update-steps] li')
    page.wait_for_function("document.querySelector('[data-update-steps] li').textContent.includes('(1m 0s)')")
    assert '(1m 0s)' in steps.nth(0).inner_text()
    assert '(' not in steps.nth(1).inner_text()
    assert '(5s)' in steps.nth(2).inner_text()
    tick(page)
    assert '(1m 0s)' in steps.nth(0).inner_text()
    assert int(steps.nth(2).inner_text().split('(')[-1].split('s)')[0]) >= 8


def test_backup_subtasks_follow_real_state_without_claiming_current_copy_is_dump(page):
    page.evaluate("""() => {proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        backup:{state:'PREPARING',started_at:new Date().toISOString(),size_bytes:null},current_copy_bytes:17191*1024**2,
        dump_size:{size_bytes:302*1024**2,complete:false}};}""")
    begin(page)
    panel=page.locator('[data-step-details]')
    rows=panel.locator('.step-table tbody tr')
    rows.nth(0).get_by_text('Em andamento',exact=True).wait_for()
    assert rows.count()==4
    assert 'Dump e catálogo' in rows.nth(0).inner_text()
    assert 'Aguardando' in rows.nth(1).inner_text()
    assert '302,0 MiB até agora' in rows.nth(0).inner_text()
    assert rows.nth(0).locator('td').count()==3
    assert '16,8 GiB processados na tabela atual (não é o tamanho do dump)' in panel.inner_text()
    page.evaluate("backupProgress.backup.state='UPLOADING';backupProgress.dump_size.complete=true")
    for _ in range(4):tick(page)
    text=panel.inner_text()
    assert 'Concluído' in rows.nth(0).inner_text()
    assert 'Em andamento' in rows.nth(1).inner_text()
    assert '302,0 MiB no total' in rows.nth(1).inner_text()
    assert 'Aguardando' in rows.nth(2).inner_text()
    assert 'observado nesta sessão' in rows.nth(0).locator('td').nth(2).get_attribute('aria-description')
    assert 'processados na tabela atual' not in text


def test_backup_checklist_uses_real_host_stage_times_and_dump_size(page):
    page.evaluate("""()=>{proof.state='BACKING_UP';proof.progress=35;
      const now=Date.now(),start=new Date(now-8000).toISOString(),end=new Date(now-5000).toISOString();
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        backup:{state:'PREPARING',started_at:start,size_bytes:null},dump_size:{size_bytes:1048576,complete:false},
        stages:[{id:'backup-space',state:'SUCCEEDED',started_at:start,finished_at:end},
          {id:'backup-dump',state:'RUNNING',started_at:end,finished_at:null},
          {id:'backup-catalog',state:'PENDING',started_at:null,finished_at:null},
          {id:'backup-upload-verify',state:'PENDING',started_at:null,finished_at:null},
          {id:'backup-finalize',state:'PENDING',started_at:null,finished_at:null}]};}""")
    begin(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    rows.nth(1).get_by_text('Em andamento',exact=True).wait_for()
    assert [rows.nth(i).locator('td').first.inner_text().split('\n')[0] for i in range(5)] == [
        'Verificar espaço','Gerar dump','Conferir catálogo','Enviar e verificar OCI','Finalizar backup']
    assert rows.nth(0).locator('td').nth(2).inner_text()=='3s'
    assert '1,0 MiB até agora' in rows.nth(1).inner_text()
    assert 'Aguardando' in rows.nth(2).inner_text()
    assert 'Últimos registros do processo de backup' in page.locator('[data-step-details]').inner_text()
    # If file telemetry falls behind the durable backup state, it cannot claim
    # an earlier step is still running or keep its elapsed clock increasing.
    page.evaluate("backupProgress.backup.state='UPLOADING'")
    for _ in range(4):tick(page)
    assert 'Não confirmado' in rows.nth(1).inner_text()
    assert rows.nth(1).locator('td').nth(2).inner_text()=='—'


def test_interrupted_backup_preserves_last_stage_without_running_clock(page):
    page.evaluate("""()=>{proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'a'.repeat(32),observed_at:new Date().toISOString(),
        backup:{state:'PREPARING',started_at:new Date().toISOString(),size_bytes:null},
        stages:[{id:'backup-space',state:'SUCCEEDED',started_at:'2026-12-18T00:00:00Z',finished_at:'2026-12-18T00:00:01Z'},
          {id:'backup-dump',state:'RUNNING',started_at:new Date().toISOString(),finished_at:null},
          {id:'backup-catalog',state:'PENDING',started_at:null,finished_at:null},
          {id:'backup-upload-verify',state:'PENDING',started_at:null,finished_at:null},
          {id:'backup-finalize',state:'PENDING',started_at:null,finished_at:null}]};}""")
    begin(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    rows.nth(1).get_by_text('Em andamento',exact=True).wait_for()
    page.evaluate("proof.state='FAILED';proof.ready=false;proof.safe_to_login=false")
    tick(page)
    assert page.locator('[data-step-title]').inner_text()=='Atualização interrompida'
    assert 'Não confirmado' in rows.nth(1).inner_text()
    assert rows.nth(1).locator('td').nth(2).inner_text()=='—'
    assert 'Interrompido; último estado observado' in page.locator('[data-step-details]').inner_text()


def test_deployment_checklist_preserves_real_order_and_does_not_guess_unobserved_steps(page):
    page.evaluate("proof.state='DRAINING'")
    begin(page)
    page.evaluate("proof.state='DEPLOYING';proof.detail_code='CHECKOUT'")
    tick(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    assert rows.count()==5
    assert [rows.nth(i).locator('td').first.inner_text().split('\n')[0] for i in range(5)] == [
        'Preparar revisão','Construir imagem','Conferir repouso','Migrar banco','Confirmar repouso']
    assert 'Em andamento' in rows.nth(0).inner_text()
    assert 'Aguardando' in rows.nth(1).inner_text()
    page.evaluate("proof.detail_code='DATABASE_MIGRATION'")
    tick(page)
    assert 'Não observado' in rows.nth(1).inner_text()
    assert 'Não observado' in rows.nth(2).inner_text()
    assert 'Em andamento' in rows.nth(3).inner_text()
    assert 'Aguardando' in rows.nth(4).inner_text()


def test_deployment_started_mid_cycle_shows_observed_migration_without_guessing_strategy(page):
    page.evaluate("proof.state='DEPLOYING';proof.detail_code='DATABASE_MIGRATION'")
    begin(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    rows.get_by_text('Migrar banco',exact=False).wait_for()
    assert rows.count()==3
    assert 'Em andamento' in rows.nth(2).inner_text()
    assert 'Confirmar repouso' not in page.locator('[data-step-details]').inner_text()


def test_validation_and_deployment_use_host_timestamps_and_expected_order(page):
    page.evaluate("""()=>{const start='2026-12-18T00:00:00Z',end='2026-12-18T00:00:05Z';
      proof.state='VALIDATING';proof.full_maintenance=true;
      proof.detail_times={VALIDATE_FETCH:{started_at:start,finished_at:end,outcome:'SUCCEEDED'},
        VALIDATE_REFERENCE:{started_at:new Date().toISOString(),finished_at:null,outcome:'RUNNING'}};}""")
    begin(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    assert [rows.nth(i).locator('td').first.inner_text().split('\n')[0] for i in range(4)] == [
        'Buscar revisão','Localizar revisão','Verificar histórico','Validar autorização']
    assert rows.nth(0).locator('td').nth(2).inner_text()=='5s'
    assert 'Em andamento' in rows.nth(1).inner_text()
    page.evaluate("""()=>{proof.state='DEPLOYING';proof.detail_code='FINAL_CHECK_POST';
      const start='2026-12-18T00:00:00Z',end='2026-12-18T00:00:05Z';
      proof.detail_times={CHECKOUT:{started_at:start,finished_at:end,outcome:'SUCCEEDED'},
        BUILD_IMAGE:{started_at:start,finished_at:end,outcome:'SUCCEEDED'},
        FINAL_CHECK_PRE:{started_at:start,finished_at:end,outcome:'SUCCEEDED'},
        DATABASE_MIGRATION:{started_at:start,finished_at:end,outcome:'SUCCEEDED'},
        FINAL_CHECK_POST:{started_at:new Date().toISOString(),finished_at:null,outcome:'RUNNING'}};}""")
    tick(page)
    assert [rows.nth(i).locator('td').first.inner_text().split('\n')[0] for i in range(5)] == [
        'Preparar revisão','Construir imagem','Conferir repouso','Migrar banco','Confirmar repouso']
    assert 'Concluído' in rows.nth(2).inner_text()
    assert 'Em andamento' in rows.nth(4).inner_text()
    assert rows.nth(2).locator('td').nth(2).inner_text()=='5s'


def test_backup_progress_rejects_uncorrelated_response(page):
    page.evaluate("""() => {proof.state='BACKING_UP';proof.progress=35;
      backupProgress={request_id:'b'.repeat(32),observed_at:new Date().toISOString(),backup:{state:'SUCCEEDED'}};}""")
    begin(page)
    page.get_by_text('Detalhes do backup indisponíveis.',exact=True).wait_for()
    assert page.get_by_text('Backup concluído',exact=False).count()==0


def test_selective_validation_does_not_claim_full_platform_restart(page):
    page.evaluate("proof={...proof,state:'VERIFYING',detail_code:'VALIDATE_COMPONENT',progress:85}")
    begin(page)
    page.get_by_text('Substituindo e validando o componente atualizado.',exact=True).wait_for()


def test_validation_checklist_shows_host_phases_in_order_and_real_proofs(page):
    page.evaluate("""() => {
      const now=Date.now(); proof.state='VERIFYING';proof.detail_code='VALIDATE';
      proof.runtime_progress={component:'full',steps:[
        {id:'database-startup',state:'SUCCEEDED',started_at:new Date(now-12000).toISOString(),finished_at:new Date(now-10000).toISOString()},
        {id:'api-startup',state:'SUCCEEDED',started_at:new Date(now-10000).toISOString(),finished_at:new Date(now-5000).toISOString()},
        {id:'workers-startup',state:'RUNNING',started_at:new Date(now-5000).toISOString(),finished_at:null},
        {id:'heartbeat:raiju',state:'PENDING',started_at:null,finished_at:null}
      ]};
    }""")
    begin(page)
    rows=page.locator('[data-step-details] .step-table tbody tr')
    rows.nth(3).get_by_text('Aguardando',exact=True).wait_for()
    assert [rows.nth(i).locator('td').first.inner_text().split('\n')[0] for i in range(4)] == [
        'Preparar banco','Iniciar API','Iniciar executores','Confirmar Raiju']
    assert 'Concluído' in rows.nth(0).inner_text()
    assert 'Em andamento' in rows.nth(2).inner_text()
    assert rows.nth(0).locator('td').nth(2).inner_text()=='2s'
    for index,color in [(0,'rgb(134, 239, 172)'),(2,'rgb(253, 224, 71)'),(3,'rgb(253, 186, 116)')]:
        assert rows.nth(index).locator('.step-status').evaluate('el=>getComputedStyle(el).color')==color
    panel=page.locator('.checkpoint-panel')
    for width,height in [(1137,588),(1143,880),(1280,720)]:
        page.set_viewport_size({'width':width,'height':height})
        assert panel.evaluate('el=>el.scrollHeight>el.clientHeight && el.scrollWidth<=el.clientWidth')
        assert page.locator('#raijin-update-session > div').evaluate(
            'el=>el.scrollHeight<=el.clientHeight && el.getBoundingClientRect().bottom<=innerHeight')
    panel.evaluate('el=>el.scrollTop=el.scrollHeight')
    tick(page)
    assert panel.evaluate('el=>el.scrollTop>0')
    assert page.locator('.update-actions a').bounding_box()['y'] < 720
    page.evaluate("""()=>{proof.state='SUCCEEDED';proof.ready=false;proof.safe_to_login=false;
      proof.readiness_checks=[{id:'database',state:'CONFIRMED',elapsed_ms:2},
        {id:'schema',state:'WAITING',elapsed_ms:5},{id:'heartbeat:raiju',state:'WAITING',elapsed_ms:1}]}""")
    tick(page)
    database=rows.filter(has_text='Conexão ao banco')
    assert 'Confirmado' in database.inner_text()
    assert 'Aguardando' in rows.filter(has_text='Schema do banco').inner_text()
    assert 'Aguardando' in rows.filter(has_text='Disponibilidade Raiju').inner_text()
    assert database.locator('td').nth(2).inner_text()=='2 ms'
    assert page.locator('#raijin-update-session').is_visible()


def test_selective_runtime_checklist_displays_only_reported_worker(page):
    page.evaluate("""()=>{proof.state='VERIFYING';proof.detail_code='VALIDATE_COMPONENT';
      proof.runtime_progress={component:'transfer',steps:[
        {id:'database-startup',state:'SUCCEEDED',started_at:'2026-12-18T00:00:00Z',finished_at:'2026-12-18T00:00:01Z'},
        {id:'workers-startup',state:'SUCCEEDED',started_at:'2026-12-18T00:00:01Z',finished_at:'2026-12-18T00:00:02Z'},
        {id:'heartbeat:raiju',state:'RUNNING',started_at:new Date().toISOString(),finished_at:null}]};}""")
    begin(page)
    panel=page.locator('[data-step-details]')
    panel.get_by_text('Confirmar Raiju',exact=False).wait_for()
    rows=panel.locator('.step-table tbody tr')
    assert 'Confirmar Raikō::Sei' not in '\n'.join(rows.nth(i).inner_text() for i in range(3))
    # The independent login gate checks all executors even for a selective update.
    assert 'Disponibilidade Raikō::Sei' in panel.inner_text()


def test_running_host_elapsed_uses_server_observation_not_browser_wall_clock(page):
    page.evaluate("""()=>{const server=Date.now()+3600000;
      proof.state='VERIFYING';proof.observed_at=new Date(server).toISOString();
      proof.runtime_progress={component:'web',steps:[
        {id:'database-startup',state:'RUNNING',started_at:new Date(server-12000).toISOString(),finished_at:null},
        {id:'api-startup',state:'PENDING',started_at:null,finished_at:null}]};}""")
    begin(page)
    row=page.locator('[data-step-details] .step-table tbody tr').first
    assert row.locator('td').nth(2).inner_text()=='12s'


def test_target_api_liveness_alone_never_unblocks_and_escape_cannot_close(page):
    begin(page)
    page.keyboard.press('Escape')
    for _ in range(3):tick(page)
    assert page.locator('#raijin-update-session').is_visible()
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.url=='http://console.test/'
    assert not page.evaluate("calls.some(call=>call.path==='/healthz')")


def test_normal_queries_and_sse_stop_while_correlated_controls_remain_available(page):
    page.evaluate("window.slow=fetch('/api/slow').catch(()=>{});window.stream=new EventSource('/api/stream/operations')")
    begin(page)
    page.wait_for_function('window.aborted===true')
    assert page.evaluate('stream.closed')
    before=page.evaluate('calls.length')
    page.evaluate("async()=>{for(const path of ['/api/operations','/api/tasks','/api/console-presence/heartbeat'])await fetch(path).catch(()=>{});new EventSource('/api/stream/operations')}")
    assert page.evaluate('calls.length')==before
    page.evaluate("fetch('/api/admin/updates/cancel',{method:'POST'})")
    assert page.evaluate("calls.some(call=>call.path==='/api/admin/updates/cancel')")


def test_outage_wrong_request_wrong_revision_and_unready_auth_preserve_the_lock(page):
    begin(page)
    page.evaluate('offline=true');tick(page)
    assert 'Reconectando' in page.locator('#raijin-update-session').inner_text()
    page.evaluate("offline=false;proof={...proof,request_id:'c'.repeat(32),state:'SUCCEEDED',ready:true,safe_to_login:true}")
    tick(page)
    page.evaluate("proof.request_id='a'.repeat(32);proof.expected_revision='d'.repeat(40)")
    tick(page)
    page.evaluate("proof.expected_revision='b'.repeat(40);authStatus=503")
    tick(page);tick(page)
    assert page.url=='http://console.test/' and page.locator('#raijin-update-session').is_visible()


@pytest.mark.parametrize('state,progress,phase',[
    ('VALIDATING',10,0),('DRAINING',15,1),('BACKING_UP',35,2),
    ('DEPLOYING',65,3),('RESTARTING',85,4),('VERIFYING',95,4),
])
def test_reconnection_preserves_last_progress_and_step_without_unlocking(page,state,progress,phase):
    page.evaluate('value=>{proof={...proof,...value}}',{'state':state,'progress':progress})
    begin(page)
    page.wait_for_function('value=>document.querySelector("progress").value===value',arg=progress)
    steps=page.locator('[data-update-steps] li')
    before=steps.evaluate_all("nodes=>nodes.map(node=>[node.style.color,node.getAttribute('aria-current')])")
    assert steps.nth(phase).get_attribute('aria-current')=='step'
    page.evaluate('offline=true')
    for _ in range(3):tick(page)
    assert 'Reconectando' in page.locator('[data-update-message]').inner_text()
    assert page.locator('progress').get_attribute('value')==str(progress)
    assert page.locator('[data-update-progress]').inner_text()==f'{progress}%'
    assert steps.evaluate_all("nodes=>nodes.map(node=>[node.style.color,node.getAttribute('aria-current')])")==before
    assert not page.locator('[data-update-cancel]').is_visible()
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.url=='http://console.test/'
    page.evaluate("fetch('/api/operations').catch(()=>{})")
    assert not page.evaluate("calls.some(call=>call.path==='/api/operations'||call.path==='/api/auth/logout')")
    page.evaluate('offline=false;proof.progress+=1')
    tick(page)
    page.wait_for_function('value=>document.querySelector("progress").value===value',arg=progress+1)
    assert 'Reconectando' not in page.locator('[data-update-message]').inner_text()
    assert page.locator('[data-update-cancel]').is_visible()==(state in ('VALIDATING','DRAINING','BACKING_UP'))


@pytest.mark.parametrize('fault',['network','http','json','request','revision','timeout'])
def test_reconnection_discards_old_readiness_proofs_but_keeps_display(page,fault):
    begin(page)
    page.evaluate("proof={...proof,state:'SUCCEEDED',progress:100,ready:true,safe_to_login:true}")
    tick(page)
    assert page.locator('progress').get_attribute('value')=='99'
    page.evaluate('''fault=>{
      if(fault==='network')offline=true;
      if(fault==='http')window.readinessStatus=503;
      if(fault==='json')window.badReadinessJson=true;
      if(fault==='request')proof.request_id='c'.repeat(32);
      if(fault==='revision')proof.expected_revision='d'.repeat(40);
      if(fault==='timeout')window.holdReadiness=true;
    }''',fault)
    tick(page)
    if fault=='timeout':page.clock.fast_forward(8100)
    page.wait_for_function("document.querySelector('[data-update-message]').textContent.includes('Reconectando')")
    assert page.locator('progress').get_attribute('value')=='99'
    assert page.locator('[data-update-steps] li').nth(4).get_attribute('aria-current')=='step'
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.url=='http://console.test/'
    page.evaluate('''() => {
      offline=false;window.readinessStatus=200;window.badReadinessJson=false;window.holdReadiness=false;
      proof.request_id='a'.repeat(32);proof.expected_revision='b'.repeat(40);
    }''')
    tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('progress').get_attribute('value')=='99'
    tick(page)
    page.wait_for_url('http://console.test/login')


def test_new_update_never_reuses_previous_update_progress(page):
    begin(page)
    page.wait_for_function('document.querySelector("progress").value===90')
    page.evaluate("offline=true;raijinUpdateSession.begin({request_id:'c'.repeat(32),revision:'d'.repeat(40)})")
    assert page.locator('progress').get_attribute('value')=='0'
    assert page.locator('[data-update-steps] li').nth(0).get_attribute('aria-current')=='step'
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_only_two_correlated_full_proofs_then_auth_readiness_trigger_logout_and_login(page):
    begin(page)
    page.evaluate("proof={...proof,state:'SUCCEEDED',progress:100,ready:true,safe_to_login:true}")
    tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('progress').get_attribute('value')=='99'
    tick(page)
    page.wait_for_url('http://console.test/login')
    record=page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))")
    assert record['phase']=='LOGIN_READY' and record['request_id']==REQUEST


def test_reload_during_install_restores_overlay_before_normal_panel_requests(page):
    begin(page)
    page.reload()
    page.locator('#raijin-update-session').wait_for()
    assert page.evaluate('raijinUpdateSession.active()')
    page.evaluate("fetch('/api/operations').catch(()=>{})")
    assert not page.evaluate("calls.some(call=>call.path==='/api/operations')")
    assert page.locator('#panel').evaluate('node=>node.inert')


@pytest.mark.parametrize('state',['FAILED','REJECTED','ROLLED_BACK'])
def test_interrupted_update_returns_to_login_automatically_only_after_safe_platform_proof(page,state):
    begin(page)
    page.evaluate('state=>{proof={...proof,state,ready:false,safe_to_login:false}}',state)
    tick(page);tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('[data-update-review]').count()==0
    page.evaluate('proof.safe_to_login=true')
    tick(page)
    assert page.url=='http://console.test/'
    tick(page)
    page.wait_for_url('http://console.test/login')
    assert not page.evaluate("JSON.parse(sessionStorage.getItem('observed-update-calls')).some(call=>call.path==='/api/admin/maintenance/resume')")


def test_rejected_unsubmitted_request_can_release_local_overlay_without_host_mutation(page):
    begin(page)
    page.evaluate('raijinUpdateSession.rejectUnsent()')
    assert page.locator('#raijin-update-session').count()==0
    assert not page.locator('#panel').evaluate('node=>node.inert')
    assert page.evaluate("sessionStorage.getItem('raijin-update-session')") is None
    assert not page.evaluate("calls.some(call=>call.method==='POST')")


@pytest.mark.parametrize('state',['VALIDATING','DRAINING','BACKING_UP','DEPLOYING','RESTARTING','VERIFYING'])
def test_in_progress_has_no_manual_probe_and_recovery_remains_hidden_with_console_button_css(page,state):
    # Real index.html uses an author display rule that overrides UA [hidden].
    page.add_style_tag(content='button{display:inline-flex}')
    page.evaluate('state=>{proof={...proof,state,progress:35}}',state)
    begin(page);tick(page)
    assert page.locator('[data-update-retry]').count()==0
    assert not page.get_by_role('button',name='Verificar novamente',exact=True).count()
    assert page.locator('[data-update-review]').count()==0
    assert page.locator('[data-update-cancel]').is_visible()==(state in ('VALIDATING','DRAINING','BACKING_UP'))
    assert page.evaluate("calls.filter(call=>call.path==='/api/update-readiness').length")>=2
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_cancel_remains_two_clicks_and_never_releases_the_screen_or_maintenance(page):
    page.evaluate("proof={...proof,state:'BACKING_UP',progress:35}")
    begin(page);tick(page)
    page.get_by_role('button',name='Cancelar atualização e manter manutenção',exact=True).click()
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/updates/cancel')")
    page.get_by_role('button',name='Confirmar cancelamento no próximo ponto seguro',exact=True).click()
    page.wait_for_function("calls.some(call=>call.path==='/api/admin/updates/cancel'&&call.method==='POST')")
    assert 'Cancelamento solicitado' in page.locator('[data-update-message]').inner_text()
    assert page.locator('#raijin-update-session').is_visible()
    assert page.locator('#panel').evaluate('node=>node.inert')
    assert page.locator('[data-update-review]').count()==0
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/maintenance/resume')")


def test_cancel_status_switches_to_english_without_unlocking(page):
    messages = json.loads(Path('app/static/locales/en-US.json').read_text())
    page.evaluate("proof={...proof,state:'BACKING_UP',cancel_requested:true}")
    begin(page)
    tick(page)
    assert 'Cancelamento solicitado' in page.locator('[data-update-message]').inner_text()
    page.evaluate("""messages=>{window.t=key=>messages[key]||key;
        document.dispatchEvent(new CustomEvent('raijin:language-changed'))}""", messages)
    assert 'Cancellation requested' in page.locator('[data-update-message]').inner_text()
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_update_checkpoints_translate_accessible_help_without_native_titles(page):
    catalog = json.loads(Path('app/static/locales/en-US.json').read_text())
    page.evaluate("""catalog=>{
      window.uiText=value=>catalog[value]||value;window.raijinLocale=()=>'en-US';
      proof={...proof,state:'DRAINING'};
    }""",catalog)
    begin(page)
    tick(page)
    assert 'Hold executors at a safe checkpoint' in page.locator('[data-update-steps]').inner_text()
    info=page.locator('.checkpoint-info[data-worker="raiju"]')
    assert 'Transfers objects from AWS to OCI' in info.get_attribute('aria-label')
    assert info.get_attribute('title') is None
    info.click()
    assert 'Transfers objects from AWS to OCI' in page.locator('.checkpoint-description:visible').inner_text()
    assert page.locator('[data-update-description][title]').count()==0


@pytest.mark.parametrize('auth_status', [200, 401])
def test_confirmed_cancel_returns_to_interface_without_forcing_logout(page, auth_status):
    page.evaluate("proof={...proof,state:'BACKING_UP',cancel_requested:true,progress:35}")
    begin(page)
    tick(page)
    assert 'Cancelamento solicitado' in page.locator('[data-update-message]').inner_text()
    page.evaluate("""status=>{authStatus=status;proof={...proof,state:'CANCELLED',
        backup_outcome:'DISCARDED',safe_to_login:false,ready:false}}""", auth_status)
    tick(page)
    assert 'descartado antes do envio' in page.locator('[data-update-message]').inner_text()
    assert page.locator('#panel').evaluate('node=>node.inert')
    page.evaluate('proof.safe_to_login=true')
    with page.expect_event('framenavigated', predicate=lambda frame: frame == page.main_frame):
        page.clock.fast_forward(3100)
        page.clock.fast_forward(3100)
    page.wait_for_load_state('domcontentloaded')
    page.locator('#raijin-update-session').wait_for(state='hidden')
    assert page.url == 'http://console.test/' + ('login' if auth_status == 401 else '')
    assert page.evaluate("sessionStorage.getItem('raijin-update-session')") is None
    assert not page.evaluate("JSON.parse(sessionStorage.getItem('observed-update-calls')).some(call=>call.path==='/api/auth/logout'||call.path==='/api/admin/maintenance/resume')")


@pytest.mark.parametrize('state',['BACKING_UP','SUCCEEDED'])
def test_inconsistent_safe_to_login_never_skips_terminal_success_readiness(page,state):
    page.evaluate('state=>{proof={...proof,state,ready:false,safe_to_login:true}}',state)
    begin(page);tick(page);tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('#panel').evaluate('node=>node.inert')


def test_two_safe_proofs_must_agree_on_terminal_outcome_and_installed_revision(page):
    begin(page)
    page.evaluate("proof={...proof,state:'REJECTED',ready:false,safe_to_login:true}")
    tick(page)
    page.evaluate("proof={...proof,state:'ROLLED_BACK',revision:'c'.repeat(40)}")
    tick(page)
    assert page.url=='http://console.test/'
    assert page.locator('#panel').evaluate('node=>node.inert')
    tick(page)
    page.wait_for_url('http://console.test/login')
