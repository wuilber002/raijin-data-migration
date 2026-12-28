"""Financial dialog versions, race cancellation and non-disruptive refresh."""

import json
import os
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': 1280, 'height': 900})
        page.set_content('<div id="wave-cost-modal" class="hidden"><h2 id="wave-cost-title"></h2>'
            '<div id="wave-cost-content"></div></div>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.duration=String;
          window.t=(key,values)=>key==='migrationCost.sourceTitle'?'Estimativa de custo — source '+values.name:key;
          window.openModal=selector=>$(selector).classList.remove('hidden');
          window.closeModal=selector=>$(selector).classList.add('hidden');
          window.renders=0;window.calls=0;window.say=()=>{throw Error('Unexpected toast')};
          window.data={wave_id:64,totals:{one_time:12},read_model:{version:7,availability:'AVAILABLE',computed_at:'2026-12-03T00:00:00Z'}};
          window.api=async()=>{calls++;return data};
          window.selection=id=>({path:`/api/waves/${id}/cost-estimate`,title:`Wave #${id}`,render:d=>{
            renders++;$('#wave-cost-content').innerHTML=`<button>Value ${d.totals.one_time}</button>`;
          }});
        }''')
        catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                    for locale in ('en-US', 'pt-BR')}
        page.evaluate(r"""catalogs=> {
          window.t=(key,values={})=>(catalogs[raijinLocale()][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""", catalogs)
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/console-cost-modal.js').read_text())
        yield page
        browser.close()


def test_cost_dialog_retains_last_data_and_focus_with_one_inline_message_and_no_sse_reads(page):
    page.evaluate('RaijinCostModal.load(selection(64))')
    assert 'Versão 7' in page.locator('#cost-read-info .help').get_attribute('data-popup-text')
    assert page.locator('#wave-cost-content').bounding_box()['y'] >= (
        page.locator('#cost-read-info').bounding_box()['y']+page.locator('#cost-read-info').bounding_box()['height'])
    page.locator('#wave-cost-content button').evaluate("node=>node.dataset.sentinel='kept'")
    page.locator('#wave-cost-content button').focus()
    page.evaluate('RaijinCostModal.load(selection(64))')
    assert page.evaluate('renders') == 1
    assert page.locator('#wave-cost-content button:focus[data-sentinel=kept]').count() == 1
    page.evaluate('''() => {
      for(let i=0;i<10;i++)RaijinCostModal.publication({family:'wave-cost',wave_id:64,version:8});
    }''')
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#cost-read-info').count() == 1 and page.evaluate('calls') == 2
    page.evaluate("api=async()=>{calls++;throw Error('Preparing persisted information')};RaijinCostModal.load(selection(64))")
    assert 'Atualização indisponível' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#wave-cost-content button[data-sentinel=kept]').inner_text() == 'Value 12'
    page.evaluate("api=async()=>({...data,read_model:{...data.read_model,availability:'STALE'}})")
    page.locator('#cost-read-info button').click()
    assert 'Dados desatualizados' in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('renders') == 1


def test_cost_dialog_localizes_an_unavailable_estimate_without_refetching(page):
    page.evaluate("""async()=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      api=async()=>{calls++;throw Error('provider unavailable')};
      await RaijinCostModal.load({...selection(64),title:()=>locale==='pt-BR'?'Estimativa de custo':'Cost estimate'});
    }""")
    assert 'Estimativa ainda indisponível' in page.locator('#wave-cost-content').inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert page.locator('#wave-cost-title').inner_text() == 'Cost estimate'
    assert 'Estimate not available yet' in page.locator('#wave-cost-content').inner_text()
    assert 'Could not read the estimate' in page.locator('#cost-read-info').inner_text()
    assert 'provider unavailable' not in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('calls') == 1


def test_cost_dialog_waits_for_admission_without_repeating_action(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{const timer=window.setTimeout;window.attempts=0;window.optionsSeen=[];
      window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeCost=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=async(path,options)=>{attempts++;optionsSeen.push(options);
        return attempts===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:data};
      void RaijinCostModal.load(selection(64));
    }''')
    page.wait_for_function('typeof resumeCost === "function"')
    assert page.evaluate('attempts')==1
    assert page.evaluate('optionsSeen[0].managedRead') is True
    page.evaluate('resumeCost()')
    page.wait_for_function("document.querySelector('#wave-cost-content').textContent.includes('Value 12')")
    assert page.evaluate('attempts')==2


def test_cost_dialog_displays_late_response_after_temporal_warnings(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{const timer=window.setTimeout;window.warnings={};
      window.setTimeout=(fn,ms,...args)=>{if(ms===120000||ms===300000){warnings[ms]=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=()=>new Promise(resolve=>window.finishCost=resolve);
      void RaijinCostModal.load(selection(64));
    }''')
    page.wait_for_function('typeof finishCost === "function"')
    assert page.locator('[data-panel-read-progress]').count()==0
    page.evaluate('warnings[120000]()')
    assert 'demorando' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate('warnings[300000]()')
    assert 'continua pendente' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate('finishCost(data)')
    page.wait_for_function("document.querySelector('#wave-cost-content').textContent.includes('Value 12')")
    assert page.locator('[data-panel-read-progress]').count()==0


def test_cost_dialog_serializes_reads_and_rejects_late_results_for_another_wave_or_closed_modal(page):
    page.evaluate('''() => {
      window.requests=[];api=(path,options)=>new Promise(resolve=>requests.push({path,signal:options.signal,resolve}));
      window.first=RaijinCostModal.load(selection(64));window.same=RaijinCostModal.load(selection(64));
    }''')
    assert page.evaluate('first===same')
    page.evaluate('() => {window.second=RaijinCostModal.load(selection(65))}')
    assert page.evaluate('requests[0].signal.aborted')
    page.evaluate('requests[1].resolve({...data,wave_id:65});second')
    page.evaluate('requests[0].resolve({...data,totals:{one_time:999}});first')
    assert page.locator('#wave-cost-title').inner_text() == 'Wave #65'
    assert page.locator('#wave-cost-content button').inner_text() == 'Value 12'
    page.evaluate('''() => {
      window.third=RaijinCostModal.load(selection(66));
      closeModal('#wave-cost-modal');
    }''')
    page.wait_for_function('requests[2].signal.aborted')
    page.evaluate('requests[2].resolve(data);third')
    assert page.locator('#wave-cost-modal').evaluate("node=>node.classList.contains('hidden')")
    assert page.locator('#wave-cost-content button').count() == 0


def test_missing_cost_is_preparing_not_zero_and_project_switch_cancels_it(page):
    page.evaluate("api=async()=>{throw Error('Preparando informações persistidas')};RaijinCostModal.load(selection(64))")
    assert page.locator('#wave-cost-content').inner_text() == 'Estimativa ainda indisponível.'
    assert 'Versão' not in page.locator('#cost-read-info').inner_text()
    page.evaluate("document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert page.locator('#wave-cost-modal').evaluate("node=>node.classList.contains('hidden')")
    assert page.locator('#cost-read-info').count() == 0


def test_cost_publication_routing_preserves_dialog_without_reloading_other_panels(page):
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
    page.evaluate('RaijinCostModal.load(selection(64))')
    page.evaluate('''() => {
      window.apiReadCache=new Map();
      return RaijinPublicationRefresh.refresh([
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-cost',wave_id:65,source_id:1,migration_project_id:2,version:9},
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-cost',wave_id:64,source_id:1,migration_project_id:2,version:8}
      ],{view:'queue',projectId:'2',sourceId:'1'});
    }''')
    assert page.evaluate('calls') == 1
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()


@pytest.mark.parametrize('corruption', ['document', 'totals', 'generation'])
def test_source_cost_pages_append_without_rebuilding_and_refuse_another_document(page, corruption):
    source = Path('app/static/index.html').read_text()
    page.evaluate('''() => {
      window.fmt=String;window.money=(v,c)=>`${v??'?'} ${c}`;window.bytes=String;
      window.escape=v=>String(v).replaceAll('<','&lt;');
    }''')
    page.add_script_tag(content=source[source.index('function renderSourceCost('):source.index('function addSourceCostButton(')])
    page.evaluate('''() => {
      data={source_id:1,source_name:'Source A',currency:'USD',waves:3,totals:{one_time:12},
        wave_estimates:[{wave_id:64,one_time:4,complete:true}],
        pagination:{document:'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',total:3,has_more:true,next_wave_id:64},
        read_model:{version:7,availability:'AVAILABLE',computed_at:'2026-12-03T00:00:00Z'}};
      window.sourceSelection={path:'/api/sources/1/cost-estimate?after_wave_id=0&limit=200',
        title:'Source A',render:(d,o)=>{renders++;renderSourceCost(d,o)},relocalize:renderSourceCost};
      window.paths=[];
      api=async path=>{calls++;paths.push(path);return data};
    }''')
    page.evaluate('RaijinCostModal.load(sourceSelection)')
    page.locator('#source-cost-wave-rows tr').evaluate("row=>row.dataset.sentinel='kept'")
    page.evaluate('''() => {
      api=path=>{calls++;paths.push(path);return new Promise(resolve=>window.resolveMore=resolve)};
      window.more=RaijinCostModal.moreSource();window.duplicate=RaijinCostModal.moreSource();
    }''')
    assert page.evaluate('calls') == 2
    assert page.locator('#source-cost-more').is_disabled()
    assert 'expected_document=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' in page.evaluate('paths.at(-1)')
    page.evaluate('''() => {resolveMore({...data,wave_estimates:[{wave_id:65,one_time:4,complete:true}],
      pagination:{...data.pagination,next_wave_id:65}});return more}''')
    assert page.locator('#source-cost-wave-rows tr').count() == 2
    assert page.locator('#source-cost-wave-rows tr[data-sentinel=kept]').count() == 1
    assert page.locator('#source-cost-page-info').inner_text() == '2 de 3 waves.'
    page.evaluate('''corruption => {
      api=async()=>{calls++;return {...data,wave_estimates:[{wave_id:66,one_time:4,complete:true}],
        totals:corruption==='totals'?{one_time:999}:data.totals,
        read_model:corruption==='generation'?{...data.read_model,generation:'another-generation'}:data.read_model,
        pagination:{...data.pagination,document:corruption==='document'?'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb':data.pagination.document,has_more:false}}};
      return RaijinCostModal.moreSource();
    }''', corruption)
    assert page.locator('#source-cost-wave-rows tr').count() == 2
    assert 'Página inconsistente' in page.locator('#cost-read-info').inner_text()
    page.locator('#source-cost-more').focus()
    page.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.locator('#source-cost-page-info').inner_text() == '2 of 3 waves.'
    assert 'Inconsistent page. Refresh the estimate.' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#source-cost-wave-rows tr').count() == 2
    assert page.locator('#source-cost-more:focus').inner_text() == 'Load more waves'
    page.evaluate('''() => {
      for(let i=0;i<10;i++)RaijinCostModal.publication({family:'source-cost',source_id:1,version:8});
    }''')
    assert page.evaluate('calls') == 3
    assert page.locator('#cost-read-info').count() == 1


def test_wave_cost_relocalizes_estimate_and_cached_popup_without_fetch(page):
    source = Path('app/static/index.html').read_text()
    page.evaluate("""() => {
      window.locale='en-US';window.raijinLocale=()=>locale;
      window.fmt=window.bytes=window.escape=window.tierLabelMarkup=String;window.money=String;
      document.body.insertAdjacentHTML('beforeend','<button id="wave-cost-test" class="cost-action">Cost</button>');
      window.RaijinPanelReads={fetchLong:api};
    }""")
    page.add_script_tag(content=source[source.index('function renderWaveCost('):source.index('async function removeAwsConnection(')])
    page.add_script_tag(content=source[source.index('function costTooltip('):source.index('async function loadWaveCostTooltip(')])
    page.evaluate("""async () => {
      data={...data,totals:{one_time:12,recurring_monthly:5},
        total_completeness:{one_time:false},missing_rates:['sample_rate'],quantities:{objects:2,archive_objects:1},
        components:[{key:'source_reads',quantity:2,unit:'requests',rate:null}]};
      await showWaveCost(64);
      await loadCostTooltip($('#wave-cost-test'),'/api/waves/64/cost-estimate',()=>true);
    }""")
    assert 'Estimated one-time cost (partial)' in page.locator('#wave-cost-content').inner_text()
    assert '1 missing rate(s)' in page.locator('#wave-cost-test').get_attribute('data-cost-help')
    page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Custo único estimado (parcial)' in page.locator('#wave-cost-content').inner_text()
    assert 'Leituras de objetos S3 durante a transferência' in page.locator('#wave-cost-content').inner_text()
    assert '1 tarifa(s) ausente(s)' in page.locator('#wave-cost-test').get_attribute('data-cost-help')
    assert page.evaluate('calls') == 2


def test_source_publication_from_replacement_generation_can_restart_version_at_one(page):
    page.evaluate('''() => {
      data={...data,source_id:1,read_model:{...data.read_model,generation:'old-generation',version:20}};
      window.sourceSelection={...selection(64),path:'/api/sources/1/cost-estimate?after_wave_id=0&limit=200'};
      return RaijinCostModal.load(sourceSelection);
    }''')
    page.locator('#wave-cost-content button').focus()
    page.evaluate("RaijinCostModal.publication({family:'source-cost',source_id:1,generation:'old-generation',version:1})")
    assert 'mais recente' not in page.locator('#cost-read-info').inner_text()
    page.evaluate("RaijinCostModal.publication({family:'source-cost',source_id:1,generation:'new-generation',version:1})")
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('calls') == 1 and page.locator('#wave-cost-content button:focus').count() == 1


def test_generation_resync_offers_manual_refresh_without_network_or_reconstruction(page):
    page.evaluate('''() => {
      data={...data,read_model:{...data.read_model,generation:'old-generation'}};
      return RaijinCostModal.load(selection(64));
    }''')
    page.locator('#wave-cost-content button').evaluate("node=>node.dataset.sentinel='kept'")
    page.evaluate("RaijinCostModal.publication({kind:'RESYNC',generation:'new-generation'})")
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#wave-cost-content button[data-sentinel=kept]').count() == 1
    assert page.evaluate('calls') == page.evaluate('renders') == 1


@pytest.mark.parametrize('response_version,notice', [(7, 'mais recente'), (9, None), (10, None)])
def test_publications_during_initial_cost_read_compare_against_response(page, response_version, notice):
    page.evaluate("""()=>{
      window.api=()=>new Promise(resolve=>{calls++;window.finish=resolve});
      window.result=RaijinCostModal.load(selection(64));
      for(const version of [8,9,8])RaijinCostModal.publication({family:'wave-cost',wave_id:64,version});
      RaijinCostModal.publication({family:'wave-cost',wave_id:65,version:20});
    }""")
    page.evaluate('version=>finish({...data,read_model:{...data.read_model,version}})', response_version)
    assert page.evaluate('result')
    assert ('mais recente' in page.locator('#cost-read-info').inner_text()) == bool(notice)
    assert page.evaluate('calls') == page.evaluate('renders') == 1


def test_resync_during_cost_read_does_not_claim_a_known_version(page):
    page.evaluate("""()=>{
      window.api=()=>new Promise(resolve=>{calls++;window.finish=resolve});
      window.result=RaijinCostModal.load(selection(64));
      RaijinCostModal.publication({kind:'RESYNC'});
      finish(data);
    }""")
    assert page.evaluate('result')
    assert 'pode ter mudado' in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('calls') == page.evaluate('renders') == 1


def test_unknown_resync_offers_check_without_claiming_new_version(page):
    page.evaluate('RaijinCostModal.load(selection(64))')
    page.evaluate("RaijinCostModal.publication({kind:'RESYNC'})")
    assert 'pode ter mudado' in page.locator('#cost-read-info').inner_text()
    assert 'mais recente está disponível' not in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('calls') == page.evaluate('renders') == 1
