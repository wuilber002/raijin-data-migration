"""Opt-in real-browser checks for known/unknown/stale persisted summaries."""

import os
from pathlib import Path
import re

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in isolated Chromium UI tests")


def test_navigation_projection_age_is_inline_scoped_and_does_not_flood():
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    functions = shell[shell.index("function projectionInfoTarget("):shell.index("const API_READ_CACHE_MS=")]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1280, "height": 900})
        page.route("http://raijin.test/", lambda route: route.fulfill(content_type="text/html",
            body='<section><h2>Ondas</h2><div id="waves">Dados preservados</div></section>'))
        page.goto("http://raijin.test/")
        page.add_style_tag(content="".join(re.findall(r"<style>(.*?)</style>", shell, re.S)))
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.selectedSource='64';
          window.raijinSelectedProjectId='2';window.raijinLocale=()=> 'pt-BR';
          window.duration=v=>`${v}s`;window.networkCalls=0;window.fetch=()=>{networkCalls++;throw Error('Unexpected fetch')};
        }''')
        install_freshness(page)
        page.add_script_tag(content=functions)
        page.evaluate("""() => {
          document.body.insertAdjacentHTML('beforeend',
            '<section><div class="source-inventory-heading"><h2>Sources</h2></div><div id="source-summary"></div></section>');
          window.publish = (path, version) => showProjectionReadInfo(path, {ok:true,status:200,headers:new Headers({
            'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Version':version,
            'X-Raijin-Read-Computed-At':'2026-12-02T12:01:00Z'})});
          publish('/api/sources', 30);publish('/api/sources/64/summary', 31);
        }""")
        grouped = page.locator('.source-inventory-heading .help:visible')
        assert grouped.count() == 1
        assert 'Versão 30' in grouped.get_attribute('data-popup-text')
        assert 'Versão 31' in grouped.get_attribute('data-popup-text')
        page.evaluate("document.dispatchEvent(new Event('raijin:source-changed'))")
        assert 'Versão 31' not in grouped.get_attribute('data-popup-text')
        page.evaluate("document.dispatchEvent(new Event('raijin:project-changed'))")
        assert not grouped.count()
        page.locator('#source-summary').evaluate("node=>node.closest('section').remove()")
        def show(state):
            page.evaluate('''state => showProjectionReadInfo('/api/sources/64/waves',{
              ok:true,status:200,headers:new Headers({'X-Raijin-Read-State':state,
                'X-Raijin-Read-Version':'37','X-Raijin-Read-Computed-At':'2026-12-02T12:00:00Z'})})''', state)
        show("AVAILABLE"); show("STALE"); show("STALE")
        note = page.locator(".projection-read-info")
        assert note.count() == 1
        assert "Dados desatualizados" in note.inner_text() and "Versão 37" in note.inner_text()
        assert page.locator("#waves").inner_text() == "Dados preservados"
        assert page.locator("#waves").bounding_box()["y"] >= note.bounding_box()["y"] + note.bounding_box()["height"]
        page.evaluate("showProjectionReadInfo('/api/sources/64/waves',{ok:false,status:503,headers:new Headers()})")
        assert "Atualização indisponível" in note.inner_text()
        page.evaluate("""() => {
          for(const [path,id] of [['sources/64/summary','source-summary'],['migration-projects/2/waves','migration-project-waves']]){
            document.body.insertAdjacentHTML('beforeend','<div id="'+id+'">Totais</div>');
            showProjectionReadInfo('/api/'+path,{ok:true,status:304,headers:new Headers({
              'X-Raijin-Read-State':'STALE','X-Raijin-Read-Version':'37','X-Raijin-Read-Error':'PANEL_BUILD_ERROR'
            })});
          }
          document.querySelectorAll('.projection-read-info').forEach(renderProjectionInfo);
        }""")
        for key in ('source-summary', 'project-waves'):
            message = page.locator('#projection-info-' + key).inner_text()
            assert 'Falha na atualização' in message and 'Horário do cálculo indisponível' in message
            assert 'NaN' not in message and 'Invalid Date' not in message
        page.evaluate("""showProjectionReadInfo('/api/sources/64/summary',{ok:true,status:200,headers:new Headers({
          'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Version':'38','X-Raijin-Read-Computed-At':'2026-12-02T12:01:00Z'
        })})""")
        summary = page.locator('#projection-info-source-summary')
        assert summary.inner_text() == 'i'
        assert 'Resumo da origem: Consolidado em' in summary.get_attribute('data-popup-text')
        assert 'Versão 38' in summary.get_attribute('data-popup-text')
        page.evaluate("""() => {
          document.body.insertAdjacentHTML('beforeend','<div id="transfer-queue"></div>');
          showProjectionReadInfo('/api/transfer-queue',{ok:true,status:200,headers:new Headers({
            'X-Raijin-Read-State':'STALE','X-Raijin-Read-Version':'39','X-Raijin-Read-Error':'PANEL_BUILD_ERROR'
          })});
        }""")
        page.evaluate("selectedSource='65';document.dispatchEvent(new CustomEvent('raijin:source-changed'))")
        show("AVAILABLE")  # late response for another source must not reappear
        assert page.locator(".projection-read-info").count() == 2
        assert 'Falha na atualização' in page.locator('#projection-info-project-waves').inner_text()
        page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
        assert page.locator(".projection-read-info").count() == 1
        assert 'Falha na atualização' in page.locator('#projection-info-transfer-queue').inner_text()
        assert page.evaluate("networkCalls") == 0
        browser.close()


def test_project_waves_keep_table_on_refresh_and_failure_and_show_unknown_totals():
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    assert "const cell=row.cells[index];" not in shell
    assert "Total por onda disponível no relatório detalhado; a navegação não varre milhões de objetos." not in shell
    start = shell.index("async function loadProjectWaves(){")
    function = shell[start:shell.index("    let projectSummaryReadController=", start)]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-waves"></div>')
        page.evaluate('''() => {
          window.projectWaves=document.querySelector('#project-waves');window.projectWavesReadController=null;
          window.selected=()=> '1';window.fmt=String;window.bytes=v=>`${v} B`;
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.data={waves:[{id:64,name:'known',source_name:'source',status:'RESTORED',objects:5,bytes:1000},
            {id:65,name:'new',source_name:'source',status:'RESTORE_SCHEDULED',objects:null,bytes:null}],
            sources:[{id:1,name:'source'}],statistics_preparing_sources:[1],statistics_unavailable_sources:[1],statistics_stale_sources:[1],transfer_drain:{}};
          window.api=async(path,options)=>{window.waveRequest={path,managed:!!options.managedRead};return data};window.ask=async()=>false;window.say=()=>{};
        }''')
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate("loadProjectWaves()")
        assert page.evaluate('waveRequest.path') == '/api/migration-projects/1/waves?operational=true&limit=100'
        assert page.evaluate('waveRequest.managed')
        page.select_option('#project-waves-source-filter','1')
        page.wait_for_function("waveRequest.path.endsWith('&source_id=1')")
        rows = page.locator("tbody tr")
        assert rows.count() == 2
        assert rows.nth(0).locator("td").nth(3).inner_text() == "5"
        assert rows.nth(1).locator("td").nth(3).inner_text() == "—"
        assert rows.nth(1).locator("td").nth(4).inner_text() == "—"
        assert 'Alguns totais ainda não estão disponíveis' in page.locator('#project-waves').inner_text()
        assert 'podem estar desatualizados' in page.locator('#project-waves').inner_text()
        page.evaluate('''() => {
          document.querySelector('tbody tr').dataset.sentinel='kept';
          window.api=()=>new Promise(resolve=>window.resolveRefresh=resolve);
          window.refresh=loadProjectWaves();
        }''')
        assert page.locator("tbody tr[data-sentinel=kept]").count() == 1
        page.evaluate("resolveRefresh(data);refresh")
        assert page.locator("tbody tr[data-sentinel=kept]").count() == 1
        page.evaluate("api=async()=>{throw Error('temporary timeout')};loadProjectWaves()")
        page.evaluate("loadProjectWaves()")
        assert page.locator("tbody tr[data-sentinel=kept]").count() == 1
        assert page.locator(".project-waves-read-error").count() == 1
        page.evaluate("api=async()=>data;loadProjectWaves()")
        assert page.locator(".project-waves-read-error").count() == 0
        browser.close()


def test_project_waves_do_not_send_the_previous_projects_source_filter():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('async function loadProjectWaves(){')
    function = shell[start:shell.index('    let projectSummaryReadController=', start)]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-waves" data-project-id="1"><select id="project-waves-source-filter"><option value="9" selected>Source antiga</option></select></div>')
        page.evaluate('''() => {
          window.projectWaves=document.querySelector('#project-waves');window.projectWavesReadController=null;
          window.selected=()=>2;window.fmt=String;window.bytes=String;window.escape=String;window.calls=[];
          window.api=async path=>{calls.push(path);return {waves:[],sources:[],transfer_drain:{}}};
          window.ask=async()=>false;window.say=()=>{};
        }''')
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate('loadProjectWaves()')
        assert page.evaluate('calls') == ['/api/migration-projects/2/waves?operational=true&limit=100']
        browser.close()


def test_project_wave_retained_totals_are_display_only_and_scoped_to_page():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('    async function loadProjectWaves(){')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<div id="project-waves"></div>')
        page.evaluate("""()=>{
          window.projectWaves=document.querySelector('#project-waves');
          window.selected=()=>2;window.fmt=String;window.bytes=String;window.escape=String;
          window.wave={id:20,source_id:7,name:'a',objects:5,bytes:120,status:'RESTORED'};
          window.api=async()=>({project_id:2,waves:[wave],sources:[{id:7,name:'seven'}]});
        }""")
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=shell[start:shell.index('    const originalProjectSummary=show;',start)])
        page.evaluate('loadProjectWaves()')
        page.evaluate("wave={...wave,objects:null,bytes:null,status:'PAUSED'};loadProjectWaves()")
        assert page.locator('tbody td').all_text_contents()[2:5]==['PAUSED','5 (anterior)','120 (anterior)']
        assert 'leitura mais antiga' in page.locator('.warning').inner_text()
        assert page.evaluate('wave.objects') is None
        page.evaluate("wave.bytes=0;loadProjectWaves()")
        assert page.locator('tbody td').all_text_contents()[3:5]==['5 (anterior)','0']
        page.evaluate("wave.objects=-1;loadProjectWaves()")
        assert page.locator('.project-waves-read-error').count()==1
        assert '5 (anterior)' in page.locator('tbody').inner_text()
        page.evaluate("wave.objects=null;wave.bytes=null;loadProjectWaves()")
        assert page.locator('tbody td').all_text_contents()[3:5]==['5 (anterior)','0 (anterior)']
        page.select_option('#project-waves-source-filter','7')
        page.wait_for_function("!document.querySelector('.warning')")
        assert page.locator('tbody td').all_text_contents()[3:5]==['—','—']
        page.evaluate("wave.objects=0;wave.bytes=0;loadProjectWaves()")
        assert page.locator('tbody td').all_text_contents()[3:5]==['0','0']
        page.evaluate("wave.source_id=8;loadProjectWaves()")
        assert page.locator('.project-waves-read-error').count()==1
        browser.close()


def test_project_wave_pages_preserve_confirmed_page_and_reset_on_filter():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('    async function loadProjectWaves(){')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<div id="project-waves"></div>')
        page.evaluate("""()=>{
          window.projectWaves=document.querySelector('#project-waves');
          window.selected=()=>2;window.fmt=String;window.bytes=String;window.escape=String;
          window.calls=[];window.fail=true;
          window.api=async path=>{
            calls.push(path);
            const second=path.includes('after_id=20'),filtered=path.includes('source_id=7');
            if((second||filtered)&&fail)throw Error('offline');
            const id=second||filtered?21:20;
            return {project_id:2,waves:[{id,source_id:7,name:'item-'+id,status:'READY'}],
              sources:[{id:7,name:'seven'}],next_page:id===20?{after_source:7,after_id:20}:null};
          };
        }""")
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=shell[start:shell.index('    const originalProjectSummary=show;',start)])
        page.evaluate('loadProjectWaves()')
        page.locator('#project-waves-next').click()
        page.get_by_text('Ondas do projeto: offline').wait_for()
        assert 'item-20' in page.locator('tbody').inner_text()
        page.evaluate('fail=false')
        page.locator('#project-waves-next').click()
        page.get_by_text('Página 2').wait_for()
        assert 'item-21' in page.locator('tbody').inner_text()
        assert page.evaluate('calls[1]===calls[2] && calls[1].endsWith("after_source=7&after_id=20")')
        page.locator('#project-waves-previous').click()
        page.get_by_text('Página 1').wait_for()
        page.locator('#project-waves-next').click()
        page.get_by_text('Página 2').wait_for()
        page.evaluate('fail=true')
        page.select_option('#project-waves-source-filter','7')
        page.get_by_text('Ondas do projeto: offline').wait_for()
        assert page.locator('#project-waves-source-filter').input_value()==''
        assert page.get_by_text('Página 2').is_visible()
        page.evaluate('fail=false')
        page.select_option('#project-waves-source-filter','7')
        page.wait_for_function("!document.querySelector('.project-wave-pages')")
        assert page.evaluate('calls.at(-1).endsWith("limit=100&source_id=7")')
        browser.close()


def test_project_wave_refresh_coalesces_and_never_reuses_an_old_filter():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('    const loadProjectWavesUncoalesced=loadProjectWaves;')
    code = shell[start:shell.index('    const originalProjectSummary=show;', start)]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-waves"><select id="project-waves-source-filter"><option value="">Todos</option><option value="9">Source</option></select><p>Dados anteriores</p></div>')
        page.add_script_tag(content='''
          const projectWaves=document.querySelector('#project-waves');
          let projectWavesReadController=null,projectId=1;
          const selected=()=>projectId;
          window.calls=[];window.resolvers=[];
          let loadProjectWaves=()=>{projectWavesReadController?.abort();
            projectWavesReadController=new AbortController();
            calls.push([projectId,projectWaves.querySelector('select').value]);
            return new Promise(resolve=>resolvers.push(resolve))};
        ''')
        page.add_script_tag(content=code)
        page.evaluate('() => { loadProjectWaves();loadProjectWaves();loadProjectWaves(); }')
        assert page.evaluate('calls') == [[1, '']]
        page.evaluate('resolvers.shift()()')
        page.wait_for_function('calls.length===2')
        page.select_option('#project-waves-source-filter', '9')
        page.evaluate('() => { loadProjectWaves();resolvers.shift()(); }')
        page.wait_for_timeout(50)
        assert page.evaluate('calls') == [[1, ''], [1, ''], [1, '9']]
        assert 'Dados anteriores' in page.locator('#project-waves').inner_text()
        page.evaluate('resolvers.shift()()')
        browser.close()


def test_project_wave_notices_do_not_cancel_the_inflight_read():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('    const loadProjectWavesUncoalesced=loadProjectWaves;')
    code = shell[start:shell.index('    const originalProjectSummary=show;', start)]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="project-waves"><p>Dados anteriores</p></div>')
        install_freshness(page)
        page.add_script_tag(content='''
          const projectWaves=document.querySelector('#project-waves');
          let projectWavesReadController=null;
          const selected=()=>1;window.timers=new Map();let next=0;
          window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};
          window.clearTimeout=id=>timers.delete(id);
          let loadProjectWaves=()=>{projectWavesReadController=new AbortController();
            return new Promise(resolve=>window.finish=resolve)};
        ''')
        page.add_script_tag(content=code)
        page.evaluate('() => { loadProjectWaves(); }')
        assert page.locator('.project-waves-read-progress').count() == 0
        page.evaluate('[...timers.values()].find(t=>t.ms===120000).fn()')
        assert 'ainda estão sendo carregadas' in page.locator('.project-waves-read-progress').inner_text()
        page.evaluate('[...timers.values()].find(t=>t.ms===300000).fn()')
        assert 'continua pendente' in page.locator('.project-waves-read-progress').inner_text()
        assert page.evaluate('projectWavesReadController.signal.aborted') is False
        assert 'Dados anteriores' in page.locator('#project-waves').inner_text()
        page.evaluate('finish()')
        page.wait_for_function("!document.querySelector('.project-waves-read-progress')")
        browser.close()


@pytest.mark.parametrize("published,partial", [(False, False), (True, False), (True, True)])
def test_large_wave_lists_use_full_totals_only_when_the_reader_is_published(published, partial):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    function = shell[shell.index("async function loadWaves(){"):shell.index("async function verifyWave(")]
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<section id="view-migrations" class="active"><div id="waves"></div></section>')
        page.add_style_tag(path='app/static/list-pagination.css')
        page.add_script_tag(path='app/static/list-pagination.js')
        page.evaluate('''({published,partial}) => {
          window.$=s=>document.querySelector(s);window.selectedSource='1';window.raijinSelectedProjectId='2';
          window.sources=[{id:1,discovery_objects_inserted:20000000}];window.calls=[];window.headRenders=0;
          window.RaijinWaveReadModes=new Map([['1',published]]);window.waveListRequestController=null;
          window.waveRenderedKey='';window.waveRenderedRows=null;window.apiReadCache=new Map();
          window.cancelWaveListRead=()=>{};window.projectScopedPath=p=>p;window.raijinDecorateWaveTable=()=>{};
          window.fmt=n=>String(n);window.bytes=n=>`${n} B`;window.duration=n=>`${n}s`;
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.waveActionButtons=()=>'<button>Relatório</button>';
          window.fullRows=partial?[]:[{id:64,name:'source-wave',status:'RESTORED',objects:10,bytes:1000,
            transferred_objects:3,transferred_bytes:300,restore_tier:'BULK',restore_days:3}];
          window.headRows=[{id:64,name:'source-wave',status:'RESTORED',restore_tier:'BULK',restore_days:3}];
          window.renderWaveHeads=()=>{headRenders++;$('#waves').innerHTML='<button>Relatório</button> Apenas metadados'};
          window.api=async path=>{calls.push(path);return path.includes('/heads?')?headRows:fullRows};
        }''', {"published": published, "partial": partial})
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate("loadWaves()")
        assert page.evaluate("calls") == (["/api/sources/1/waves/heads?limit=10&page=1", "/api/sources/1/waves?published_only=true&limit=10&after_id=63"] if published else ["/api/sources/1/waves/heads?limit=10&page=1"])
        if published:
            if partial:
                assert page.locator("#waves .wave-progress-cell").inner_text() == "—"
                assert "0 B" not in page.locator("#waves").inner_text()
                assert "#64" in page.locator("#waves").inner_text()
                page.evaluate("""()=>{fullRows=[{...headRows[0],objects:10,bytes:1000,
                  transferred_objects:0,transferred_bytes:null}];return loadWaves()}""")
                assert page.locator("#waves .wave-progress-cell").inner_text() == "—"
                page.evaluate("fullRows=[{...fullRows[0],transferred_bytes:0}];loadWaves()")
                assert page.locator("#waves .wave-progress-cell").inner_text() == "0%"
            else:
                assert "30%" in page.locator("#waves").inner_text()
                page.evaluate("""async()=>{
                  const original=fullRows,good=original[0],previous=$('#waves').waveTotals;
                  for(const bad of [[good,good],[{...good,id:65},good],[{...good,source_id:2}],
                    [{...good,objects:-1}],[{...good,bytes:'1000'}],null]){
                    fullRows=bad;
                    const error=await loadWaves().catch(e=>e);
                    if(error?.retryable!==false||$('#waves').waveTotals!==previous)
                      throw Error('Invalid totals replaced the last good reading');
                  }
                  fullRows=original;
                }""")
                assert "30%" in page.locator("#waves").inner_text()
                page.evaluate("""() => {
                  window.hiddenTest=false;window.retries=[];
                  Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenTest});
                  const original=window.api;
                  api=async(path,options)=>{
                    if(path.includes('/heads?'))return original(path,options);
                    retries.push(path);
                    if(retries.length===1){
                      hiddenTest=true;
                      return {raijin_async_read:{state:'WAITING',retry_after_seconds:1}};
                    }
                    return [{...fullRows[0],transferred_bytes:800}];
                  };
                  window.refresh=loadWaves();
                }""")
                page.wait_for_function('retries.length===1')
                page.wait_for_timeout(1350)
                assert page.evaluate('retries.length') == 1
                assert '30%' in page.locator('#waves').inner_text()
                page.evaluate("hiddenTest=false;document.dispatchEvent(new Event('visibilitychange'));refresh")
                assert page.evaluate('retries.length===2 && retries[0]===retries[1]')
                assert '80%' in page.locator('#waves').inner_text()
                page.evaluate("""async()=>{
                  window.waveActionButtons=wave=>'<button>'+wave.status+':'+String(wave.objects)+'</button>';
                  api=async path=>path.includes('/heads?')?[{...headRows[0],status:'PAUSED'},
                    {...headRows[0],id:65,name:'new-wave'}]:[];
                  await loadWaves();
                }""")
                assert '80%' in page.locator('#waves tbody tr').last.inner_text()
                assert 'PAUSED' in page.locator('#waves tbody tr').last.inner_text()
                assert page.locator('#waves tbody button').last.inner_text() == 'PAUSED:null'
                assert '(anterior)' in page.locator('#waves tbody tr').last.inner_text()
                assert '(anterior)' not in page.locator('#waves tbody tr').first.inner_text()
                assert page.locator('#waves .wave-progress-cell').first.inner_text() == '—'
                assert 'anteriores' in page.locator('#waves .warning').inner_text()
                assert page.evaluate('waveRenderedRows[0].objects') is None
                page.evaluate('loadWaves()')
                assert '80%' in page.locator('#waves tbody tr').last.inner_text()
                page.evaluate("()=>{api=async path=>path.includes('/heads?')?headRows:fullRows}")
                page.evaluate("loadWaves()")
                assert '30%' in page.locator('#waves').inner_text()
                assert page.locator('#waves .warning').count()==0
            page.evaluate("loadWaves()")
            assert page.evaluate("headRenders") == 1  # no placeholder rebuild on refresh
            page.evaluate("""async () => {
              api=async path=>{
                calls.push(path);
                if(path.includes('/heads?'))return headRows;
                throw Object.assign(Error('disabled'),{status:409,code:'WAVE_TOTALS_DISABLED'});
              };
              await loadWaves();
            }""")
            assert page.evaluate("calls.slice(-2)") == ["/api/sources/1/waves/heads?limit=10&page=1", "/api/sources/1/waves?published_only=true&limit=10&after_id=63"]
            assert page.evaluate("RaijinWaveReadModes.get('1')") is False
            assert "Apenas metadados" in page.locator("#waves").inner_text()
            page.evaluate("loadWaves()")
            assert page.evaluate("calls.slice(-1)[0]") == "/api/sources/1/waves/heads?limit=10&page=1"
            assert "Apenas metadados" in page.locator("#waves").inner_text()
        else:
            assert "Apenas metadados" in page.locator("#waves").inner_text()
        browser.close()


@pytest.mark.parametrize("unknown,stale,partial", [(True, False, False), (False, True, False),
                                                  (False, False, False), (False, False, True)])
def test_summary_keeps_seven_cards_and_never_displays_unknown_as_zero(unknown, stale, partial):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    functions = shell[shell.index("  const executiveSummaryView="):
                      shell.index("  function closeProjectClosureModal()")]
    styles = "\n".join(re.findall(r"<style>(.*?)</style>", shell, re.S))
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1920, "height": 1080})
        page.set_content('''<section id="project-executive-summary-modal" class="modal">
          <div class="modal-panel wide project-executive-summary-panel">
          <h2 id="project-executive-summary-title"></h2>
          <button id="project-executive-summary-export">Exportar CSV</button>
          <div id="project-executive-summary-content"></div></div></section>''')
        page.add_style_tag(content=styles)
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinSelectedProjectId=1;
          window.openModal=()=>{};window.raijinLocale=()=> 'pt-BR';
          window.fmt=v=>Number(v).toLocaleString('pt-BR');
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.calls=[];window.api=async path=>{calls.push(path);return window.response};
        }''')
        value = None if unknown else 0
        page.evaluate("data => window.response=data", {
            "project_id": 1, "project_name": "Projeto teste", "source_count": value,
            "total_files": value, "total_size_bytes": value, "total_oci_files": value,
            "total_oci_size_bytes": value, "total_copied_percentage": value,
            "inventory_available": not unknown,
            "read_model": {"availability": "STALE" if stale else "AVAILABLE", "version": 37,
                           "computed_at": "2026-12-02T12:00:00Z"},
            "sources": [{"source_name": "<img src=x onerror=alert(1)>",
                         "inventory_status": "UNKNOWN" if unknown else "COMPLETE",
                         "partial_inventory": {"is_rediscovery": partial, "last_complete_available": not unknown,
                             "source_status": "DISCOVERING", "totals": {"objects": 17, "bytes": 1000}},
                         "aws": {"bucket_files": value, "bucket_size_bytes": value},
                         "oci": {"bucket_files": value, "bucket_size_bytes": value},
                         "percentage": {"size": value}}],
        })
        install_freshness(page)
        page.add_script_tag(content=functions)
        page.evaluate("openProjectExecutiveSummaryModal()")
        content = page.locator("#project-executive-summary-content")
        cards = content.locator(".project-executive-summary-metrics .metric")
        assert cards.count() == 7
        assert len({round(card.bounding_box()["y"]) for card in cards.all()}) == 1
        assert not page.locator("#project-executive-summary-export").is_disabled()  # Can queue and explicitly wait for the snapshot.
        assert content.locator("img").count() == 0
        info = content.locator('[data-read-model-state]')
        assert "Versão 37" in (info.inner_text() if stale else info.get_attribute('data-popup-text'))
        assert ("Versão 37" in content.inner_text()) == stale
        if unknown:
            # UNKNOWN is not evidence that a preparation is running. It is
            # rendered as an unknown value, rather than zero or a fake job.
            assert content.locator("tbody").inner_text().count("—") >= 5
            assert "valores desconhecidos não representam zero" in content.inner_text()
            assert cards.nth(1).locator("b").inner_text() == "—"
            for index in (2, 3, 4, 5):
                assert cards.nth(index).locator("b").inner_text() == "—"
        else:
            assert cards.nth(1).locator("b").inner_text() == "0"
            assert "0,00%" in content.locator("tbody").inner_text()
            assert cards.nth(2).locator("b").inner_text() == "0"
        if stale:
            assert "Dados desatualizados; última versão preservada." in content.inner_text()
        if partial:
            notice = content.locator("[data-partial-inventory]")
            assert "17 arquivo(s)" in notice.inner_text()
            assert "Último inventário completo preservado." in notice.inner_text()
            assert cards.nth(2).locator("b").inner_text() == "0"
        assert page.evaluate("calls.length") == 1
        browser.close()
