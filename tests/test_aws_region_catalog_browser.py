import os
from pathlib import Path

import pytest
from console_freshness_browser import install_freshness
from test_aws_auth_blocker_browser import setup_console


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_permission_retry_requests_only_the_selected_check():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text(encoding='utf-8')
    start = source.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-permission-retry]')")
    handler = source[start:source.index('    });', start) + len('    });')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        install_freshness(page)
        page.set_content('<table><tr><td>Evidência</td><td><button data-permission-retry data-retry-scope="SOURCE" data-retry-id="2" data-permission="s3:ListBucket" data-capability="Discovery remoto (prefixo data/)">Revalidar</button></td><td></td></tr></table>')
        page.evaluate('''() => {
          window.requests=[];
          window.selected=()=>7;
          window.EventSource=undefined;window.raijinLocale=()=> 'pt-BR';
          window.api=async(path,options)=>{requests.push({path,body:options?.body?JSON.parse(options.body):null});return options?.body?{id:'job1'}:{state:'COMPLETED',updated_at:'2026-12-16T00:00:00Z',result:{checks:[{permission:'s3:ListBucket',status:'PASSED'}]}}};
          window.say=()=>{};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/permission-watch.js').read_text())
        page.add_script_tag(content=source[source.index('    function permissionProbeReason(reason)'):source.index('    function openAwsPermissionReport(report)')])
        page.add_script_tag(content=handler)
        page.locator('button').click()
        page.wait_for_function('requests.length === 2')
        assert page.evaluate('requests[0].path') == '/api/migration-projects/7/aws-permission-probes'
        assert page.evaluate('requests[0].body') == {'scope': 'SOURCE', 'source_id': 2, 'permission': 's3:ListBucket', 'prefix': 'data/', 'confirmed': False}
        assert page.locator('td').first.inner_text() == 'Teste individual · PASSED'
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_batch_result_updates_only_matching_permission_row():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text(encoding='utf-8')
    start = source.index('    function permissionProbeReason(reason)')
    end = source.index('    function openAwsPermissionReport(report)', start)
    helpers = source[start:end]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div id="project-aws-permissions-content"><table><tr><td>A</td><td><button data-permission-retry data-retry-scope="SOURCE" data-retry-id="2" data-permission="s3:ListBucket" data-capability="Discovery remoto (prefixo data/)">Testar</button></td><td></td></tr><tr><td>B</td><td><button data-permission-retry data-retry-scope="SOURCE" data-retry-id="2" data-permission="s3:GetObject" data-capability="Leitura (prefixo data/)">Testar</button></td><td></td></tr></table></div>''')
        page.evaluate('window.$=s=>document.querySelector(s);window.raijinLocale=()=>"pt-BR"')
        page.add_script_tag(content=helpers)
        page.evaluate('''reflectPermissionProbe({scope:'SOURCE',source_id:2,permission:'s3:ListBucket',prefix:'data/',state:'COMPLETED',updated_at:'2026-12-16T00:00:00Z',result:{checks:[{permission:'s3:ListBucket',status:'PASSED'}]}})''')
        assert 'PASSED' in page.locator('tr').nth(0).locator('td').first.inner_text()
        assert page.locator('tr').nth(1).locator('td').first.inner_text() == 'B'
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_individual_csv_is_distinct_safe_and_not_duplicated():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text(encoding='utf-8')
    start = source.index('    const openAwsPermissionReportWithBatchProbes=openAwsPermissionReport;')
    end = source.index("    document.addEventListener('click',async event=>{", start)
    wrapper = source[start:end]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-aws-permissions-modal"><button id="project-aws-permissions-download"></button><div id="project-aws-permissions-content"></div></div>')
        page.add_script_tag(path='app/static/permission-individual-export.js')
        page.evaluate('''() => {window.$=s=>document.querySelector(s);window.openAwsPermissionReport=()=>{};window.selected=()=>7;window.say=()=>{};
          window.api=async()=>({items:[{scope:'SOURCE',source_id:2,permission:'s3:ListBucket',prefix:'=unsafe',state:'COMPLETED'}]});
          URL.createObjectURL=blob=>{window.csvBlob=blob;return 'blob:test'};URL.revokeObjectURL=()=>{};
          HTMLAnchorElement.prototype.click=function(){};}''')
        page.add_script_tag(content=wrapper.split('    // Keep the explanatory emoji')[0])
        page.evaluate('openAwsPermissionReport({project_id:7,connections:[],sources:[]});openAwsPermissionReport({project_id:7,connections:[],sources:[]})')
        assert page.locator('#project-aws-permissions-individual-download').count() == 1
        page.locator('#project-aws-permissions-individual-download').click()
        page.wait_for_function('window.csvBlob !== undefined')
        assert "'=unsafe" in page.evaluate('csvBlob.text()')
        browser.close()


def test_catalog_is_wired_into_aws_settings_and_limits_visible_rows():
    page = Path('app/static/index.html').read_text()
    css = Path('app/static/aws-region-catalog.css').read_text()
    script = Path('app/static/aws-region-catalog.js').read_text()
    assert '/static/aws-region-catalog.js' in page and '/static/aws-region-catalog.css' in page
    assert 'RaijinAwsRegionCatalog?.load()' in page
    assert 'max-height:calc(11rem + 2px)' in css and 'height:2.2rem' in css and 'overflow-y:auto' in css
    assert 'Consultar Regiões AWS' in script and 'last_success_at' in script


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_catalog_concurrent_refresh_displays_current_conflict_in_browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="aws-connections"></div>')
        page.evaluate('''() => {
          window.api = async (_path, options={}) => {
            if (options.method === 'POST') {
              const error = Error('Outra consulta atualizou o catálogo'); error.status=409; throw error;
            }
            return {regions:[{code:'us-east-1',name:'Norte'}],last_error_code:'TIMEOUT'};
          };
        }''')
        page.add_script_tag(content=Path('app/static/aws-region-catalog.js').read_text())
        page.evaluate('RaijinAwsRegionCatalog.load()')
        page.get_by_role('button', name='Consultar Regiões AWS').click()
        assert page.get_by_role('status').inner_text() == 'O catálogo foi atualizado por outra consulta. Atualize a lista.'
        assert page.locator('.aws-region-list li').count() == 1
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_catalog_scroll_refresh_and_last_success_on_failure():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="aws-connections"></div>')
        page.add_style_tag(content='*{box-sizing:border-box}')
        page.add_style_tag(content=Path('app/static/aws-region-catalog.css').read_text())
        page.evaluate('''() => {
          window.fail = false;
          window.api = async (_path, options = {}) => {
            if (options.method === 'POST' && fail) throw Error('Falha na rede; lista preservada');
            return {regions:Array.from({length:8},(_,i)=>({code:'region-'+i,name:'<unsafe '+i+'>'})),
              last_success_at:'2026-12-11T12:00:00Z'};
          };
        }''')
        page.add_script_tag(content=Path('app/static/aws-region-catalog.js').read_text())
        page.evaluate('RaijinAwsRegionCatalog.load()')
        assert page.get_by_text('8 regiões', exact=False).count() == 1
        rows = page.locator('.aws-region-list li')
        assert rows.count() == 8 and '<unsafe 0>' in rows.first.inner_text()
        assert page.locator('.aws-region-list').evaluate('(e) => e.scrollHeight > e.clientHeight')
        assert page.locator('.aws-region-list').evaluate('''e => {
          const rows=[...e.querySelectorAll('li')], bottom=e.getBoundingClientRect().bottom;
          return rows[4].getBoundingClientRect().bottom <= bottom && rows[5].getBoundingClientRect().bottom > bottom;
        }''')
        page.evaluate('window.fail = true')
        page.get_by_role('button', name='Consultar Regiões AWS').click()
        assert 'última lista válida foi preservada' in page.get_by_role('status').inner_text()
        assert rows.count() == 8
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_catalog_shows_last_attempt_separately_from_last_success():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page(timezone_id='UTC')
        setup_console(page,'<div id="aws-connections"></div>')
        page.evaluate('''() => {
          window.calls=[]; window.updates=0;
          document.addEventListener('raijin:aws-region-catalog-updated',()=>updates++);
          window.api=async(path,options={})=>{
            calls.push(options.method||'GET');
            if(options.method==='POST')return new Promise(resolve=>window.finish=resolve);
            return {regions:[{code:'us-east-1',name:'Virginia'}],
              last_attempt_at:'2026-12-12T15:30:00Z', last_success_at:'2026-12-11T12:00:00Z',last_error_code:'TIMEOUT'};
          };
        }''')
        page.add_script_tag(content=Path('app/static/aws-region-catalog.js').read_text())
        page.evaluate('RaijinAwsRegionCatalog.load()')
        summary = page.locator('.aws-region-catalog .hint').nth(1).inner_text()
        assert 'Última tentativa: 12/12/2026' in summary and '15:30' in summary
        assert 'Última consulta bem-sucedida: 11/12/2026' in summary and '12:00' in summary
        assert 'tempo de resposta esgotado' in page.get_by_role('status').inner_text()
        page.evaluate("window.row=document.querySelector('.aws-region-list li')")
        page.evaluate("setLanguage('en')")
        summary=page.locator('.aws-region-catalog .hint').nth(1).inner_text()
        assert '1 region · Last attempt:' in summary and '3:30:00 PM' in summary
        assert 'Last successful check: 12/11/2026' in summary
        assert 'request timed out (TIMEOUT)' in page.get_by_role('status').inner_text()
        page.get_by_role('button',name='Check AWS regions').click()
        page.evaluate("setLanguage('pt')")
        assert page.get_by_role('button',name='Consultar Regiões AWS').is_disabled()
        assert 'Consultando regiões' in page.get_by_role('status').inner_text()
        assert page.evaluate('updates===1 && row.isConnected')
        page.evaluate("finish({regions:[],last_attempt_at:'invalid'})")
        page.evaluate("setLanguage('en')")
        assert '0 regions · Last attempt: date unavailable' in page.locator('.aws-region-catalog').inner_text()
        assert 'Region catalog updated' in page.get_by_role('status').inner_text()
        assert page.evaluate('calls')==['GET','POST']
        assert page.evaluate('updates')==2
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_region_route_health_is_displayed_and_tested_manually():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        setup_console(page, '<div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);
          window.escape=v=>String(v).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
          window.RaijinAwsRegionCatalog={get:()=>({regions:[]})};window.say=()=>{};window.calls=[];
          window.regions=[{id:7,aws_region:'sa-east-1',control_bucket:'controle',active:true,
            route_health:{S3:{status:'UNAVAILABLE',reason:'TimeoutError'},STS:{status:'AVAILABLE'}}}];
          window.api=async(path,options={})=>{calls.push({path,method:options.method});return options.method==='POST'?{}:regions};
        }''')
        page.add_script_tag(content=script)
        page.add_script_tag(content=Path('app/static/regional-maintenance.js').read_text())
        page.add_style_tag(content=Path('app/static/button-tooltips.css').read_text())
        page.add_script_tag(content=Path('app/static/button-tooltips.js').read_text())
        page.evaluate("regions[0].route_health.S3.observed_at='2026-12-24T10:00:00Z';awsConnectionProfileId=2;renderAwsConnectionRegions()")
        assert 'S3: TLS indisponível (TimeoutError)' in page.locator('#aws-connection-regions').inner_text()
        assert 'STS: TLS acessível' in page.locator('#aws-connection-regions').inner_text()
        assert 'não confirma autenticação' in page.locator('#aws-connection-regions').inner_text()
        route=page.get_by_role('button',name='Testar rota')
        route.focus()
        tooltip=page.locator('#raijin-button-tooltip')
        tooltip.wait_for(state='visible')
        assert 'Não verifica credenciais' in tooltip.inner_text()
        page.evaluate("setLanguage('en')")
        panel=page.locator('#aws-connection-regions')
        assert 'does not check credentials' in tooltip.inner_text()
        assert 'control bucket' in panel.get_by_role('button',name='Edit').get_attribute('data-tooltip-description')
        assert 'S3: TLS unavailable (TimeoutError)' in panel.inner_text()
        assert 'STS: TLS reachable' in panel.inner_text()
        assert panel.locator('time').evaluate('el=>el.innerText===new Date(el.dateTime).toLocaleString("en-US")')
        page.evaluate("setLanguage('pt')")
        assert page.evaluate('calls.length')==1
        page.get_by_role('button',name='Testar rota').click()
        page.wait_for_function("calls.some(c=>c.method==='POST'&&c.path==='/api/aws-connections/2/regions/7/test-route')")
        page.evaluate("""()=>{
          window.say=message=>window.notice=message;
          window.api=async(path,options)=>{calls.push({path,method:options.method});
            throw Error('Configuração alterada durante o teste; resultados descartados.')};
        }""")
        page.get_by_role('button',name='Testar rota').click()
        page.wait_for_function("typeof notice==='function'")
        assert 'resultados descartados' in page.evaluate('notice()')
        page.evaluate("setLanguage('en')")
        assert 'Results were discarded' in page.evaluate('notice()')
        assert page.evaluate("calls.filter(item=>item.method==='POST').length")==2
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_region_profile_modes_and_catalog_selection_in_modal():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text()
    start = source.index('let awsConnectionProfileId=0;')
    script = source[start:source.index('</script>', start)]
    styles_start = source.rfind('<style', 0, source.index('#aws-connection-profile-modal .aws-profile-endpoints'))
    styles_end = source.index('</style>', styles_start)
    styles = source[source.index('>', styles_start)+1:styles_end]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        setup_console(page, '''<div id="aws-connection-profile-modal">
          <h2 id="aws-connection-profile-title"></h2><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.add_style_tag(content=styles)
        page.evaluate('''() => {
          window.$=selector=>document.querySelector(selector);
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
          window.awsConnections=[{id:2,label:'Conta'}];window.calls=[];
          window.RaijinAwsRegionCatalog={load:async()=>{},get:()=>({regions:[{code:'us-east-1',name:'Norte'},{code:'sa-east-1',name:'São Paulo'}]})};
          window.api=async(path,options={})=>{if(options.method==='POST')calls.push(JSON.parse(options.body));return path.endsWith('/roles')?{}:[]};
          window.openModal=()=>{};window.loadAwsConnections=async()=>{};window.say=()=>{};
        }''')
        page.add_script_tag(content=script)
        page.evaluate('openAwsConnectionProfiles(2)')
        page.locator('#aws-profile-region').wait_for()
        assert page.locator('#aws-profile-region option').count() == 3
        page.locator('#aws-profile-region').select_option('sa-east-1')
        page.locator('#aws-profile-access').select_option('PUBLIC')
        assert page.locator('.aws-profile-endpoints').is_hidden()
        assert 'cobrança de saída' in page.locator('#aws-profile-access-note').inner_text()
        page.locator('#aws-profile-access').select_option('PRIVATE')
        assert page.locator('.aws-profile-endpoints').is_visible()
        assert page.locator('#aws-profile-s3').get_attribute('required') is not None
        assert 'STS e S3 Control sem URL usam endpoints públicos regionais' in page.locator('#aws-profile-access-note').inner_text()
        page.locator('#aws-profile-s3').fill('https://private.example')
        page.locator('#aws-profile-control-bucket').fill('control-bucket')
        page.evaluate("setLanguage('en')")
        assert page.locator('#aws-connection-profile-title').inner_text() == 'AWS regional configuration — Conta'
        assert 'Enter the private S3 endpoint.' in page.locator('#aws-profile-access-note').inner_text()
        assert page.locator('#aws-profile-region').input_value() == 'sa-east-1'
        assert page.locator('#aws-profile-s3').input_value() == 'https://private.example'
        assert page.locator('#aws-profile-control-bucket').input_value() == 'control-bucket'
        page.evaluate("setLanguage('pt')")
        assert 'Informe o endpoint S3 privado.' in page.locator('#aws-profile-access-note').inner_text()
        assert page.evaluate('calls.length') == 0
        page.locator('#aws-connection-region-form button[type=submit]').click()
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].aws_region') == 'sa-east-1'
        assert page.evaluate('calls[0].access_mode') == 'PRIVATE'
        assert page.evaluate('calls[0].s3_endpoint_url') == 'https://private.example'
        page.wait_for_function("document.querySelector('#aws-profile-region').value === ''")
        page.locator('#aws-profile-region').select_option('us-east-1')
        page.locator('#aws-profile-access').select_option('PRIVATE')
        page.locator('#aws-profile-s3').fill('https://old-private.example')
        page.locator('#aws-profile-sts').fill('https://old-sts.example')
        page.locator('#aws-profile-s3control').fill('https://old-control.example')
        page.locator('#aws-profile-ca').fill('/tmp/old-ca.pem')
        page.locator('#aws-profile-access').select_option('PUBLIC')
        page.locator('#aws-profile-control-bucket').fill('control-bucket')
        page.locator('#aws-connection-region-form button[type=submit]').click()
        page.wait_for_function('calls.length===2')
        public = page.evaluate('calls[1]')
        assert public['access_mode'] == 'PUBLIC' and public['aws_region'] == 'us-east-1'
        assert all(public[field] is None for field in ('s3_endpoint_url', 'sts_endpoint_url',
            's3control_endpoint_url', 'tls_ca_bundle_path'))
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_region_list_ignores_late_response_for_previous_connection():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
          window.escape=v=>String(v);window.RaijinAwsRegionCatalog={get:()=>({regions:[]})};
          window.api=path=>path.includes('/2/')?new Promise(resolve=>window.finishOld=resolve):
            Promise.resolve([{id:8,aws_region:'us-east-1',control_bucket:'current',active:true}]);
        }''')
        page.add_script_tag(content=script)
        page.evaluate('''async()=>{awsConnectionProfileId=2;window.oldRead=renderAwsConnectionRegions();
          awsConnectionProfileId=3;await renderAwsConnectionRegions();
          finishOld([{id:7,aws_region:'sa-east-1',control_bucket:'stale',active:true}]);await oldRead}''')
        assert 'us-east-1' in page.locator('#aws-connection-regions').inner_text()
        assert 'sa-east-1' not in page.locator('#aws-connection-regions').inner_text()
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_region_list_ignores_older_response_for_same_connection():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
          window.escape=v=>String(v);window.RaijinAwsRegionCatalog={get:()=>({regions:[]})};
          window.calls=0;window.api=()=>++calls===1?new Promise(resolve=>window.finishOld=resolve):
            Promise.resolve([{id:8,aws_region:'us-east-1',control_bucket:'current',active:true}]);
        }''')
        page.add_script_tag(content=script)
        page.evaluate('''async()=>{awsConnectionProfileId=2;window.oldRead=renderAwsConnectionRegions();
          await renderAwsConnectionRegions();
          finishOld([{id:7,aws_region:'sa-east-1',control_bucket:'stale',active:true}]);await oldRead}''')
        assert 'us-east-1' in page.locator('#aws-connection-regions').inner_text()
        assert 'sa-east-1' not in page.locator('#aws-connection-regions').inner_text()
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_profile_opens_shell_before_roles_and_catalog_are_ready():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="aws-connection-profile-modal" class="hidden"><h2 id="aws-connection-profile-title"></h2>
          <button form="aws-connection-roles-form">Salvar</button><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.escape=String;
          window.awsConnections=[{id:2,label:'Teste'}];window.api=path=>path.endsWith('/roles')
            ?new Promise(resolve=>window.finishRoles=resolve):Promise.resolve([{id:3,aws_region:'sa-east-1',control_bucket:'control',active:true}]);
          window.RaijinAwsRegionCatalog={load:()=>new Promise(resolve=>window.finishCatalog=resolve),get:()=>({regions:[]})};
          window.openModal=s=>$(s).classList.remove('hidden');window.say=()=>{};
        }''')
        page.add_script_tag(content=script)
        page.evaluate('void openAwsConnectionProfiles(2)')
        assert page.locator('#aws-connection-profile-modal').get_attribute('class')==''
        assert page.get_by_role('button',name='Salvar').is_disabled()
        assert 'Carregando roles' in page.locator('#aws-connection-roles-form').inner_text()
        page.wait_for_function("document.querySelector('#aws-connection-regions').textContent.includes('sa-east-1')")
        assert 'Carregando opções regionais' in page.locator('#aws-connection-region-form').inner_text()
        assert page.get_by_role('button',name='Editar').is_disabled()
        assert page.get_by_role('button',name='Testar rota').is_disabled()
        page.evaluate("finishRoles({migration_role_arn:'role-nova'});finishCatalog()")
        page.wait_for_function("document.querySelector('#aws-role-migration')?.value==='role-nova'")
        assert page.get_by_role('button',name='Salvar').is_enabled()
        page.locator('#aws-profile-region').wait_for()
        assert page.get_by_role('button',name='Editar').is_enabled()
        assert page.get_by_role('button',name='Testar rota').is_enabled()
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_saved_region_catalog_retries_transient_error_with_modal_signal():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="aws-connections"></div>')
        page.evaluate('''()=>{window.calls=0;window.timers=new Map();let next=10000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;Math.random=()=>0;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);
          window.api=async()=>{calls++;if(calls===1)throw Object.assign(Error('temporário'),{status:503});
            return {regions:[{code:'sa-east-1',name:'São Paulo'}]}}}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/aws-region-catalog.js').read_text())
        page.evaluate('''()=>{window.controller=new AbortController();window.result=RaijinAwsRegionCatalog.load({signal:controller.signal})}''')
        page.wait_for_function('[...timers.values()].some(item=>item.ms===5000)')
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,value])=>value.ms===5000);timers.delete(id);item.fn()}''')
        assert page.evaluate('result') is True
        assert page.evaluate('calls')==2
        assert page.evaluate('RaijinAwsRegionCatalog.get().regions[0].code')=='sa-east-1'
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_late_role_save_does_not_refresh_or_notify_another_connection():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text();start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<input id="aws-role-migration" value="role"><input id="aws-role-batch" value="batch">')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.notices=[];window.refreshes=0;
          window.say=message=>notices.push(message);window.loadAwsConnections=async()=>refreshes++;
          window.api=(path,options)=>new Promise(resolve=>window.finishSave=()=>resolve({path,options}))}''')
        page.add_script_tag(content=script)
        page.evaluate('''()=>{awsConnectionProfileId=2;awsConnectionProfileController=new AbortController();
          window.pending=saveAwsConnectionRoles({preventDefault(){}});awsConnectionProfileId=3;finishSave()}''')
        page.evaluate('pending')
        assert page.evaluate('notices')==[] and page.evaluate('refreshes')==0
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_late_regional_edit_cannot_replace_newer_selection():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text();start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<form id="aws-connection-region-form"></form>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.calls=[];window.say=()=>{};
          window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}))}''')
        page.add_script_tag(content=script)
        page.evaluate('''()=>{awsConnectionProfileId=2;renderAwsConnectionRegionForm=region=>window.chosen=region.id;
          window.oldRead=editAwsConnectionRegion(1);window.newRead=editAwsConnectionRegion(2)}''')
        assert page.evaluate('calls.length')==2
        page.evaluate('''()=>{calls[1].resolve([{id:2}]);calls[0].resolve([{id:1}])}''')
        page.evaluate('Promise.all([oldRead,newRead])')
        assert page.evaluate('chosen')==2
        assert page.evaluate('calls.every(call=>call.opts.readTimeoutMs===0)')
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_profile_roles_retry_does_not_repeat_region_read():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;');script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="aws-connection-profile-modal" class="hidden"><h2 id="aws-connection-profile-title"></h2>
          <button form="aws-connection-roles-form">Salvar</button><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.escape=String;
          window.awsConnections=[{id:2,label:'Teste'}];window.rolesCalls=0;window.regionCalls=0;window.timers=new Map();let next=9000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;Math.random=()=>0;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);
          window.api=async path=>{if(path.endsWith('/roles')){rolesCalls++;if(rolesCalls===1)throw Object.assign(Error('temporário'),{status:503});return {migration_role_arn:'role'}}
            regionCalls++;return [{id:3,aws_region:'sa-east-1',control_bucket:'control',active:true}]};
          window.RaijinAwsRegionCatalog={load:async()=>{},get:()=>({regions:[]})};
          window.openModal=s=>$(s).classList.remove('hidden');window.say=()=>{};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text());page.add_script_tag(content=script)
        page.evaluate('void openAwsConnectionProfiles(2)')
        page.wait_for_function("document.querySelector('#aws-connection-regions').textContent.includes('sa-east-1')")
        assert page.get_by_role('button',name='Salvar').is_disabled()
        page.wait_for_function('[...timers.values()].some(item=>item.ms===5000)')
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,value])=>value.ms===5000);timers.delete(id);item.fn()}''')
        page.wait_for_function("document.querySelector('#aws-role-migration')?.value==='role'")
        assert page.get_by_role('button',name='Salvar').is_enabled()
        assert page.evaluate('[rolesCalls,regionCalls]')==[2,1]
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_region_catalog_failure_preserves_list_and_disables_dependent_actions():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text();start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="aws-connection-profile-modal" class="hidden"><h2 id="aws-connection-profile-title"></h2>
          <button form="aws-connection-roles-form">Salvar</button><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.escape=String;
          window.awsConnections=[{id:2,label:'Teste'}];window.api=async path=>path.endsWith('/roles')?{}
            :[{id:3,aws_region:'sa-east-1',control_bucket:'control',active:true}];
          window.RaijinAwsRegionCatalog={load:async()=>false,get:()=>null};window.openModal=s=>$(s).classList.remove('hidden');window.say=()=>{}}''')
        page.add_script_tag(content=script);page.evaluate('openAwsConnectionProfiles(2)')
        assert 'sa-east-1' in page.locator('#aws-connection-regions').inner_text()
        assert 'indisponível' in page.locator('#aws-connection-region-form').inner_text()
        assert page.get_by_role('button',name='Editar').is_disabled()
        assert page.get_by_role('button',name='Testar rota').is_disabled()
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_profile_roles_failure_does_not_block_region_list():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        setup_console(page, '''<div id="aws-connection-profile-modal" class="hidden"><h2 id="aws-connection-profile-title"></h2>
          <button form="aws-connection-roles-form">Salvar</button><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.escape=String;
          window.awsConnections=[{id:2,label:'Teste'}];window.calls=[];window.api=path=>{calls.push(path);return path.endsWith('/roles')
            ?Promise.reject(Error('falha real')):Promise.resolve([{id:3,aws_region:'sa-east-1',control_bucket:'control',active:true}]);};
          window.RaijinAwsRegionCatalog={load:async()=>{},get:()=>({regions:[]})};
          window.openModal=s=>$(s).classList.remove('hidden');window.say=()=>{};
        }''')
        page.add_script_tag(content=Path('app/static/regional-maintenance.js').read_text())
        page.add_script_tag(content=script)
        page.evaluate('openAwsConnectionProfiles(2)')
        assert 'Roles indisponíveis' in page.locator('#aws-connection-roles-form').inner_text()
        assert 'sa-east-1' in page.locator('#aws-connection-regions').inner_text()
        assert page.get_by_role('button',name='Salvar').is_disabled()
        assert page.get_by_role('button',name='Editar').is_enabled()
        bucket=page.locator('#aws-profile-control-bucket')
        bucket.fill('bucket-teste')
        page.evaluate("setLanguage('en')")
        alert=page.get_by_role('alert')
        assert 'Roles unavailable: Unexpected response' in alert.inner_text()
        assert 'falha real' not in alert.inner_text()
        assert bucket.input_value()=='bucket-teste'
        assert page.get_by_role('button',name='Edit').is_enabled()
        page.evaluate("setLanguage('pt')")
        assert 'Roles indisponíveis: Resposta inesperada' in alert.inner_text()
        assert bucket.input_value()=='bucket-teste'
        assert page.evaluate('calls.length')==2
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_closed_profile_does_not_apply_late_roles_or_regions():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    close=next(line for line in source.splitlines() if line.startswith('function closeAwsConnectionProfileModal()'))
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="aws-connection-profile-modal" class="hidden"><h2 id="aws-connection-profile-title"></h2>
          <button form="aws-connection-roles-form">Salvar</button><form id="aws-connection-roles-form"></form>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form></div>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.escape=String;window.raijinLocale=()=> 'pt-BR';
          window.awsConnections=[{id:2,label:'Teste'}];window.RaijinAwsRegionCatalog={load:async()=>{},get:()=>({regions:[]})};
          window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
          window.openModal=s=>$(s).classList.remove('hidden');window.closeModal=s=>$(s).classList.add('hidden');window.say=()=>{};
        }''')
        page.add_script_tag(content=script+'\n'+close)
        page.evaluate('void openAwsConnectionProfiles(2)')
        page.wait_for_function('calls.length===2')
        page.evaluate('''()=>{closeAwsConnectionProfileModal();calls[0].resolve({migration_role_arn:'antiga'});calls[1].resolve([])}''')
        assert page.locator('#aws-connection-profile-modal').get_attribute('class')=='hidden'
        assert page.locator('#aws-role-migration').count()==0
        assert page.locator('#aws-profile-region').count()==0
        assert page.evaluate('calls.every(call=>call.options.signal.aborted)')
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_reopening_same_connection_ignores_older_roles_response():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    start=source.index('let awsConnectionProfileId=0;')
    script=source[start:source.index('</script>',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('''<div id="aws-connection-profile-title"></div><div id="aws-connection-roles-form"></div>
          <div id="aws-connection-regions"></div><form id="aws-connection-region-form"></form>''')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.escape=v=>String(v);
          window.awsConnections=[{id:2,label:'Teste'}];window.RaijinAwsRegionCatalog={load:async()=>{},get:()=>({regions:[]})};
          window.opened=0;window.openModal=()=>opened++;window.say=()=>{};window.rolesCalls=0;
          window.api=path=>path.endsWith('/roles')?(++rolesCalls===1?new Promise(resolve=>window.finishOld=resolve):
            Promise.resolve({migration_role_arn:'new'})):Promise.resolve([]);
        }''')
        page.add_script_tag(content=script)
        page.evaluate('''async()=>{window.oldOpen=openAwsConnectionProfiles(2);await openAwsConnectionProfiles(2);
          finishOld({migration_role_arn:'old'});await oldOpen}''')
        assert page.locator('#aws-role-migration').input_value()=='new'
        assert page.evaluate('opened')==2  # Each request opens its skeleton immediately.
        browser.close()


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_catalog_appears_in_real_aws_settings_modal_with_local_responses():
    from urllib.parse import urlparse
    playwright = pytest.importorskip('playwright.sync_api')
    root = Path('app/static')
    html = (root / 'index.html').read_text().replace(
        '</body>', '<script src="/static/console-auth-ui.js"></script></body>')
    submitted = []
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_default_timeout(6000)
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        def respond(route):
            path = urlparse(route.request.url).path
            if path == '/':
                route.fulfill(content_type='text/html', body=html)
            elif path.startswith('/static/'):
                name = path.removeprefix('/static/')
                target = root / name
                if not target.resolve().is_relative_to(root.resolve()) or not target.is_file():
                    route.fulfill(status=404, body='')
                elif name.endswith('.json'):
                    route.fulfill(content_type='application/json', body=target.read_text())
                elif name.endswith(('.js', '.css')):
                    kind = 'text/css' if name.endswith('.css') else 'application/javascript'
                    route.fulfill(content_type=kind, body=target.read_text())
                else:
                    route.fulfill(status=404, body='')
            elif path == '/api/auth/me':
                route.fulfill(json={'enabled':False})
            elif path in ('/api/sources', '/api/migration-projects'):
                route.fulfill(json=[])
            elif path == '/api/aws-connections/region-catalog':
                route.fulfill(json={'regions':[{'code':'us-east-1','name':'Norte'}],
                                    'last_success_at':'2026-12-11T12:00:00Z'})
            elif path == '/api/aws-connections':
                route.fulfill(json=[{'id':2,'label':'Conta teste','aws_account_id':'123456789012',
                                     'regions':[],'sources':0}])
            elif path == '/api/aws-connections/2/regions':
                if route.request.method == 'POST':
                    submitted.append(route.request.post_data_json)
                    route.fulfill(json={'id':5})
                else:
                    route.fulfill(json=[])
            elif path == '/api/aws-connections/2/roles':
                route.fulfill(json={'migration_role_arn':'arn:aws:iam::123456789012:role/migration',
                                    'batch_operations_role_arn':'arn:aws:iam::123456789012:role/batch'})
            elif path == '/api/aws-secrets':
                route.fulfill(json={'secrets':[]})
            else:
                route.fulfill(json={})
        page.route('https://raijin.test/**', respond)
        page.goto('https://raijin.test/', wait_until='domcontentloaded')
        page.evaluate("raijinI18nReady")
        page.evaluate("setLanguage('pt')")
        page.wait_for_function("window.raijinConsoleRole === 'ADMIN'")
        page.evaluate("openSettingsSection('settings-aws')")
        modal = page.locator('#settings-topic-modal')
        assert modal.get_by_role('button', name='Consultar Regiões AWS').is_visible()
        modal.get_by_text('us-east-1 — Norte').wait_for(state='visible')
        assert modal.get_by_text('1 região ·', exact=False).is_visible()
        modal.get_by_role('button', name='Roles e perfis regionais').click()
        profile = page.locator('#aws-connection-profile-modal')
        assert not errors
        profile.wait_for(state='visible')
        profile.locator('#aws-profile-region option[value="us-east-1"]').wait_for(state='attached')
        assert profile.locator('#aws-profile-region option[value="us-east-1"]').count() == 1
        profile.locator('#aws-profile-access').select_option('PUBLIC')
        assert profile.locator('.aws-profile-endpoints').is_hidden()
        assert 'cobrança de saída' in profile.locator('#aws-profile-access-note').inner_text()
        profile.locator('#aws-profile-region').select_option('us-east-1')
        profile.locator('#aws-profile-control-bucket').fill('control-bucket')
        page.evaluate("setLanguage('en')")
        assert profile.get_by_role('button',name='Add region').is_visible()
        assert profile.locator('#aws-profile-region').input_value() == 'us-east-1'
        assert profile.locator('#aws-profile-control-bucket').input_value() == 'control-bucket'
        assert profile.locator('#aws-profile-access').input_value() == 'PUBLIC'
        assert profile.locator('#aws-role-migration').input_value().endswith('/migration')
        assert not submitted
        page.evaluate("setLanguage('pt')")
        with page.expect_response(lambda response: response.url.endswith('/api/aws-connections/2/regions')
                                  and response.request.method == 'POST'):
            profile.get_by_role('button', name='Adicionar região').click()
        assert submitted[0]['aws_region'] == 'us-east-1'
        assert submitted[0]['access_mode'] == 'PUBLIC' and submitted[0]['s3_endpoint_url'] is None
        assert len(submitted) == 1
        assert not errors
        browser.close()
