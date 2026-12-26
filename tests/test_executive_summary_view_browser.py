"""Real modal lifecycle with controlled clock/network; no external requests."""
import json
import os
from pathlib import Path
import re

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def page():
    pw = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    functions = shell[shell.index('  const executiveSummaryView='):
                      shell.index('  function closeProjectClosureModal()')]
    with pw.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page(timezone_id='America/Sao_Paulo')
        page.clock.install()
        page.set_content("""
          <style>.hidden{display:none}</style>
          <section id="project-executive-summary-modal" class="modal hidden">
            <h2 id="project-executive-summary-title"></h2>
            <button id="project-executive-summary-export">Exportar CSV</button>
            <div id="project-executive-summary-content"></div>
          </section>""")
        page.evaluate("""() => {
          window.$=s=>document.querySelector(s);window.raijinSelectedProjectId=1;
          window.raijinSelectedProjectName='Projeto um';window.raijinLocale=()=> 'pt-BR';
          window.openModal=s=>$(s).classList.remove('hidden');
          window.closeModal=s=>$(s).classList.add('hidden');
          window.fmt=v=>Number(v).toLocaleString('pt-BR');
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.calls=[];window.pending=[];window.fail=false;window.defer=false;window.preparing=false;
          window.point=(id=Number(raijinSelectedProjectId),version=1)=>({
            project_id:id,project_name:'Projeto '+id,source_count:1,
            total_files:20000000,total_size_bytes:4000000000000,total_oci_files:1,
            total_oci_size_bytes:100,total_copied_percentage:25,inventory_available:true,
            sources:[{source_name:'source '+id,aws:{bucket_files:20000000,bucket_size_bytes:4000000000000},
              oci:{bucket_files:1,bucket_size_bytes:100},percentage:{size:25}}],
            read_model:{availability:'AVAILABLE',generation:'a',version,computed_at:'2026-12-07T12:00:00Z'}});
          window.response=point();
          window.api=async(path,options={})=>{
            calls.push({path,signal:options.signal});
            if(defer)return new Promise(resolve=>pending.push(resolve));
            if(fail)throw Error('<img src=x onerror=alert(1)> timeout');
            if(preparing)return {project_id:Number(raijinSelectedProjectId),project_name:'Projeto um',
              state:'PREPARING',message:'Primeira preparação em segundo plano; não reiniciada.',
              read_model:{availability:'PREPARING',reason_codes:['SNAPSHOT_MISSING']}};
            return response;
          };
        }""")
        install_freshness(page)
        page.add_script_tag(path='app/static/s3-tier-icon.js')
        page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('(()=>{const tooltip=document.createElement(') and 's3-tier-icon' in line))
        page.add_style_tag(content='\n'.join(line for line in shell.splitlines() if line.strip().startswith((
            '.s3-tier-icon{', '.executive-tier-cell ', '.executive-source-progress{',
            '.executive-delivery-status.source-status-completed-empty{',
        ))))
        page.add_script_tag(content=functions)
        yield page
        browser.close()


def content(page):
    return page.locator('#project-executive-summary-content')


def test_copy_estimate_switches_locale_and_refreshes_without_a_new_inventory_version(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""async catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      response.sources[0].source_id=17;
      response.sources[0].aws.bucket_name='hidden-bucket-name';
      response.sources.push({source_id:18,source_name:'Without estimate'});
      response.copy_estimate={remaining_seconds:104400,total_seconds:6400800,
        covered_sources:1,total_sources:2,preliminary:true,
        sources:{17:{remaining_seconds:104400,total_seconds:6400800}}};
      await openProjectExecutiveSummaryModal();
    }""", catalogs)
    card = content(page).locator('[data-executive-copy-estimate]')
    assert 'Tempo estimado de cópia' in card.inner_text()
    assert '1 d 5 h restante' in card.inner_text()
    assert '74 d 2 h para copiar tudo' in card.inner_text()
    assert 'Estimativa parcial' in card.inner_text()
    table = content(page).locator('.project-executive-summary-table')
    source = table.locator('[data-source-id="17"]')
    assert table.get_by_role('columnheader', name='Restante', exact=True).count() == 1
    assert table.get_by_role('columnheader', name='Para copiar tudo', exact=True).count() == 1
    assert 'hidden-bucket-name' in table.inner_text()
    assert source.locator('[data-copy-duration="remaining"]').inner_text() == '1 d 5 h'
    assert source.locator('[data-copy-duration="total"]').inner_text() == '74 d 2 h'
    assert table.locator('[data-source-id="18"] [data-copy-duration]').all_inner_texts() == ['—', '—']
    icon = card.locator('.help')
    assert 'Origens com estimativa: 1 de 2' in icon.get_attribute('data-popup-text')
    assert icon.get_attribute('title') is None
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Estimated copy time' in card.inner_text()
    assert '1 d 5 h remaining' in card.inner_text()
    assert '74 d 2 h to copy everything' in card.inner_text()
    assert 'Partial estimate' in card.inner_text() and page.evaluate('calls.length') == 1
    assert table.get_by_role('columnheader', name='Remaining', exact=True).count() == 1
    assert table.get_by_role('columnheader', name='To copy everything', exact=True).count() == 1
    page.evaluate("""async()=>{response={...response,copy_estimate:{...response.copy_estimate,
      remaining_seconds:0,sources:{17:{remaining_seconds:0,total_seconds:6400800}}}};
      await refreshProjectExecutiveSummary(1,executiveSummaryView.token)}""")
    assert '0 min remaining' in card.inner_text()
    assert source.locator('[data-copy-duration="remaining"]').inner_text() == '0 min'


def test_open_executive_error_changes_language_without_retrying(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate("""async catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      fail=true;await openProjectExecutiveSummaryModal();
    }""", catalogs)
    notice=content(page).locator('[data-executive-read-status]')
    assert 'Não foi possível atualizar o resumo' in notice.inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Could not refresh the summary' in notice.inner_text()
    assert '<img src=x onerror=alert(1)>' in notice.inner_text()
    assert notice.locator('img').count()==0
    assert page.evaluate('calls.length')==1


def test_source_progress_is_localized_without_another_read(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate("""async catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=key=>catalogs[locale][key]||key;
      response.source_count=4;
      response.source_progress_counts={not_started:1,in_progress:1,completed:1,unavailable:1};
      response.sources[0].delivery_progress={state:'completed_empty',percentage:100};
      await openProjectExecutiveSummaryModal();
    }""", catalogs)
    card = content(page).locator('.executive-source-progress')
    assert card.locator(':scope > span').all_inner_texts() == [
        '1 / 4', 'Não iniciadas', '1 / 4', 'Iniciadas', '1 / 4', 'Concluídas', '1 / 4', 'Indisponíveis',
    ]
    badge = content(page).locator('.executive-delivery-status.source-status-completed-empty')
    assert badge.inner_text() == '100,00%'
    assert 'origem está vazia' in badge.get_attribute('data-popup-text')
    assert badge.get_attribute('title') is None
    assert badge.evaluate('node => getComputedStyle(node).backgroundColor') == 'rgb(63, 98, 18)'
    badge.focus()
    assert 'origem está vazia' in page.locator('.raijin-tooltip:not(.hidden)').inner_text()
    page.evaluate("""()=>{
      window.locale='en-US';
      document.dispatchEvent(new CustomEvent('raijin:language-changed'));
    }""")
    assert card.locator(':scope > span').all_inner_texts() == [
        '1 / 4', 'Not started', '1 / 4', 'In progress', '1 / 4', 'Completed', '1 / 4', 'Unavailable',
    ]
    assert badge.inner_text() == '100.00%'
    assert 'source is empty' in badge.get_attribute('data-popup-text')
    assert page.evaluate('calls.length') == 1


def test_executive_tiers_have_live_tooltips_and_no_duplicate_or_empty_icons(page):
    page.evaluate("""async()=>{
      const source=response.sources[0];
      response.sources=['STANDARD','INTELLIGENT_TIERING / STANDARD / STANDARD','—',null].map(
        (bucket_tier,i)=>({...source,source_id:i+1,aws:{...source.aws,bucket_tier}}));
      await openProjectExecutiveSummaryModal();
    }""")
    cells=content(page).locator('.executive-tier-cell')
    assert cells.all_inner_texts()==['','','—','—']
    assert cells.nth(0).locator('svg').count()==1
    icons=cells.nth(1).locator('svg')
    assert icons.count()==2
    icons.first.hover()
    tooltip=page.locator('.raijin-tooltip:not(.hidden)')
    assert 'INTELLIGENT_TIERING' in tooltip.inner_text(timeout=2000)
    icons.last.focus()
    assert 'STANDARD' in tooltip.inner_text(timeout=2000)


def test_project_tier_totals_are_not_source_totals(page):
    page.evaluate("""async()=>{
      response.source_count=2;
      response.sources=[1,2].map(i=>({...response.sources[0],source_id:i,
        aws:{bucket_tier:'STANDARD',bucket_files:i,bucket_size_bytes:i*100,
          tier_totals:{STANDARD:{objects:i,bytes:i*100}}}}));
      response.total_files=3;response.total_size_bytes=300;
      await openProjectExecutiveSummaryModal();
    }""")
    summary=content(page)
    popup=page.locator('.raijin-tooltip:not(.hidden)')
    summary.locator('.executive-tier-cell svg').first.hover()
    assert 'Tamanho: 100 B' in popup.inner_text(timeout=3000)
    consolidated=summary.locator('.executive-summary-metric svg.s3-tier-icon')
    consolidated.focus()
    assert 'Tamanho: 300 B' in popup.inner_text() and 'Arquivos: 3' in popup.inner_text()
    page.evaluate("async()=>{response.total_size_bytes=301;response.read_model.version++;await openProjectExecutiveSummaryModal()}")
    assert consolidated.count()==0
    page.evaluate("async()=>{response.total_size_bytes=300;response.read_model.version++;await openProjectExecutiveSummaryModal()}")
    assert consolidated.count()==1
    page.evaluate("async()=>{delete response.sources[1].aws.tier_totals;await openProjectExecutiveSummaryModal()}")
    assert consolidated.count()==0


def test_executive_publication_uses_open_project_and_one_follow_up(page):
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
    page.evaluate("""()=>{
      window.notifyProject=id=>RaijinPublicationRefresh.refresh(
        [{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'executive',migration_project_id:id}],
        {view:'migrations',projectId:'1'});
      defer=true;void openProjectExecutiveSummaryModal();
      for(let i=0;i<12;i++)notifyProject(1);
    }""")
    page.clock.run_for(6000)
    assert page.evaluate('calls.length') == 1
    page.evaluate('defer=false;response=point(1,2);pending.shift()(point())')
    page.clock.run_for(10)
    assert page.evaluate('calls.length') == 2
    assert 'Versão 2' in content(page).locator('[data-read-model-state]').get_attribute('data-popup-text')
    page.evaluate('notifyProject(2)')
    page.clock.run_for(6000)
    assert page.evaluate('calls.length') == 2
    page.evaluate('closeProjectExecutiveSummaryModal();notifyProject(1)')
    page.clock.run_for(60000)
    assert page.evaluate('calls.length') == 2


def test_summary_reconnect_burst_and_update_session_do_not_start_parallel_polls(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("for(let i=0;i<8;i++)raijinExecutivePublication({kind:'RESYNC'})")
    page.clock.run_for(3000)
    assert page.evaluate('calls.length') == 1
    page.clock.run_for(2100)
    assert page.evaluate('calls.length') == 2
    page.evaluate("window.raijinUpdateSession={active:()=>true};raijinExecutivePublication({kind:'RESYNC'})")
    page.clock.run_for(60000)
    assert page.evaluate('calls.length') == 2


def test_hidden_summary_resumes_once_and_resync_respects_failure_delay(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""()=>{
      window.hideTab=hidden=>{
        Object.defineProperty(document,'hidden',{value:hidden,configurable:true});
        document.dispatchEvent(new Event('visibilitychange'));
      };hideTab(true);
    }""")
    page.clock.run_for(90000)
    assert page.evaluate('calls.length') == 1
    page.evaluate("fail=true;hideTab(false);raijinExecutivePublication({kind:'RESYNC'})")
    page.clock.run_for(10)
    assert page.evaluate('calls.length') == 2
    page.evaluate("fail=false;raijinExecutivePublication({kind:'RESYNC'})")
    page.clock.run_for(29000)
    assert page.evaluate('calls.length') == 2
    page.clock.run_for(1100)
    assert page.evaluate('calls.length') == 3


def test_preparation_age_survives_polls_and_same_version_clears_blockers(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""response={project_id:1,project_name:'Projeto um',state:'PREPARING',
        read_model:{availability:'PREPARING'},preparation:{blocked_sources:[]}}""")
    page.clock.run_for(150100)
    assert 'demorando mais' in content(page).inner_text()
    page.clock.run_for(180000)
    assert 'continua pendente' in content(page).inner_text()
    assert content(page).locator('.metric').count()==7
    page.evaluate('response=point()')
    page.clock.run_for(10100)
    assert content(page).locator('[data-executive-blockers],[data-executive-read-status]').count()==0


def test_first_preparation_is_explicit_and_becomes_ready_without_reopening(page):
    page.evaluate('preparing=true;openProjectExecutiveSummaryModal()')
    assert 'Primeira preparação' in content(page).inner_text()
    assert content(page).locator('.metric').count() == 0
    assert not page.locator('#project-executive-summary-export').is_disabled()
    page.evaluate('preparing=false')
    page.clock.run_for(10_001)
    assert content(page).locator('.metric').count() == 7
    assert 'Versão 1' in content(page).locator('[data-read-model-state]').get_attribute('data-popup-text')
    assert page.evaluate('calls.length') == 2


def test_partial_summary_shows_good_sources_and_specific_blocker_without_fabricated_zero(page):
    page.evaluate("""() => {
      response=point();response.source_count=2;
      response.coverage={state:'PARTIAL',available_sources:1,blocked_sources:1,preparing_sources:0,total_sources:2};
      response.available_totals={total_files:20000000,total_size_bytes:4000000000000,
        total_oci_files:1,total_oci_size_bytes:100,total_copied_percentage:25};
      response.total_files=null;response.total_size_bytes=null;response.inventory_available=false;
      response.sources[0].source_id=1;response.sources[0].summary={state:'AVAILABLE'};
      response.sources.push({source_id:18,source_name:'<img src=x onerror=alert(1)>',
        summary:{state:'BLOCKED',reason_code:'DISCOVERY_FAILED',message:'AWS PermanentRedirect: revise a região e o endpoint.'},
        last_complete_inventory:{aws_files:77,aws_bytes:5000,completed_at:'2026-12-01T12:00:00Z'},
        aws:{bucket_name:'blocked',bucket_files:null,bucket_size_bytes:null},
        oci:{bucket_files:null,bucket_size_bytes:null},percentage:{size:null}});
      openProjectExecutiveSummaryModal();
    }""")
    assert content(page).locator('tbody tr').count()==2
    assert 'Resumo parcial: 1 de 2' in content(page).inner_text()
    assert 'não o projeto inteiro' in content(page).inner_text()
    bad=content(page).locator('tr[data-source-id="18"]')
    assert 'Bloqueada' in bad.inner_text() and 'PermanentRedirect' in bad.inner_text()
    assert 'Último inventário completo: 77' in bad.inner_text()
    assert 'não incluída nos totais atuais' in bad.inner_text()
    assert bad.locator('td').nth(5).inner_text()=='—'
    assert bad.locator('td').nth(7).inner_text()=='—'
    assert '20.000.000' in content(page).locator('.metric').nth(2).inner_text()
    assert 'parcial' in content(page).locator('.metric').nth(2).inner_text()
    assert content(page).locator('img').count()==0
    assert not page.locator('#project-executive-summary-export').is_disabled()
    # A source-only state change must repaint even before Root changes version.
    page.evaluate("response.sources[1].summary={state:'PREPARING',reason_code:'SUMMARY_PREPARING',message:'Inventário em consolidação.'}")
    page.clock.run_for(30_001)
    assert 'Preparando' in bad.inner_text() and 'Leitura processada: indisponível' in bad.inner_text()
    page.evaluate('response=point(1,2)')
    page.clock.run_for(30_001)
    assert content(page).locator('[data-executive-partial]').count()==0
    assert content(page).locator('tbody tr').count()==1


def test_blocked_preparation_shows_safe_sources_and_recovers_automatically(page):
    page.evaluate("""() => {
      response={project_id:1,project_name:'Projeto um',state:'ERROR',
        message:'O consolidador registrou falhas; há discovery com falha.',
        read_model:{availability:'PREPARING'},preparation:{consecutive_failures:4,
          last_error_code:'LOCK_NOT_AVAILABLE',last_error_at:'2026-12-08T11:55:35Z',
          blocked_sources:[{source_id:18,source_name:'<img src=x onerror=alert(1)>',reason_code:'DISCOVERY_FAILED'}]}};
      openProjectExecutiveSummaryModal();
    }""")
    assert content(page).locator('[data-executive-read-status]').get_attribute('class')=='warning'
    assert 'LOCK_NOT_AVAILABLE' in content(page).inner_text()
    assert '#18' in content(page).inner_text() and 'Falha no discovery' in content(page).inner_text()
    assert content(page).locator('img').count()==0 and content(page).locator('.metric').count()==0
    page.evaluate('response=point()')
    page.clock.run_for(10_001)
    assert content(page).locator('.metric').count()==7
    assert content(page).locator('[data-executive-blockers]').count()==0


def test_missing_telemetry_does_not_fabricate_values_or_expose_internal_preparation_details(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].summary={state:'PREPARING',message:'Inventário em consolidação.',preparation:{
        phase:'ENUMERATING',message:'Lendo inventário em lotes.',checkpoint_id:900,
        last_progress_at:'2026-12-08T12:00:00Z'}};
      openProjectExecutiveSummaryModal();
    }""")
    progress=content(page).locator('[data-source-preparation]')
    assert progress.inner_text().splitlines()==[
        'Leitura processada: indisponível','Último avanço registrado: 08/12/2026, 09:00:00.',
        'Vazão em trabalho: indisponível']
    assert 'checkpoint' not in progress.inner_text()
    page.evaluate("response.sources[0].summary.preparation={phase:'WAITING_PUBLICATION',message:'<img src=x onerror=alert(1)>',checkpoint_id:999}")
    page.clock.run_for(30_001)
    assert 'checkpoint' not in progress.inner_text() and '<img' not in progress.inner_text()
    assert 'Último avanço registrado: ainda não registrado' in progress.inner_text() and content(page).locator('img').count()==0


def test_preparation_performance_is_displayed_and_refreshed_without_new_summary_version(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].summary={state:'PREPARING',message:'Preparando.',preparation:{
        phase:'ENUMERATING',progress_scope:'ENUMERATION',performance:{preparation_restarts:0,
          phases:{ENUMERATION:{objects_per_second:123.5,wait_seconds:42}}}}};
      openProjectExecutiveSummaryModal();
    }""")
    line=content(page).locator('[data-source-preparation-performance]')
    assert line.inner_text()=='Vazão em trabalho: 123,500 objetos/s'
    assert 'espera' not in content(page).inner_text() and 'reinícios' not in content(page).inner_text()
    page.evaluate('response.sources[0].summary.preparation.performance.phases.ENUMERATION.objects_per_second=250')
    page.clock.run_for(30_001)
    assert line.inner_text()=='Vazão em trabalho: 250,000 objetos/s'
    page.evaluate('response.sources[0].summary.preparation.performance={phases:{}}')
    page.clock.run_for(30_001)
    assert line.inner_text()=='Vazão em trabalho: indisponível'


def test_preparing_source_has_exactly_requested_three_lines_without_auxiliary_messages(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].last_complete_inventory={aws_files:77,aws_bytes:5000,completed_at:'2026-12-01T12:00:00Z'};
      response.sources[0].summary={state:'PREPARING',message:'Inventário em consolidação.',preparation:{
        phase:'ENUMERATING',message:'Lendo inventário em lotes.',checkpoint_id:900,
        processed_percentage:10.3899,processed_objects:34351,total_objects:330640,percentage_lower_bound:true,
        progress_scope:'ENUMERATION',last_progress_at:'2026-12-09T05:11:02Z',last_turn_at:new Date().toISOString(),
        performance:{preparation_restarts:2,phases:{ENUMERATION:{objects_per_second:800.9864,wait_seconds:42}}}}};
      openProjectExecutiveSummaryModal();
    }""")
    row=content(page).locator('tbody tr')
    assert row.locator('[data-source-preparation]').inner_text().splitlines()==[
        'Leitura processada: ≥ 10,38% (34.351/330.640 objs)',
        'Último avanço registrado: 09/12/2026, 02:11:02.',
        'Vazão em trabalho: 800,986 objetos/s']
    assert row.locator('td').first.inner_text().splitlines()==['source 1',
        'Leitura processada: ≥ 10,38% (34.351/330.640 objs)',
        'Último avanço registrado: 09/12/2026, 02:11:02.',
        'Vazão em trabalho: 800,986 objetos/s']
    assert row.locator('[data-source-last-turn],[data-source-summary-reason],[data-last-complete-inventory]').count()==0


def test_processing_percentage_and_last_advance_are_separate_from_delivery_and_repaint(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].summary={state:'PREPARING',message:'Inventário em consolidação.',preparation:{
        phase:'ENUMERATING',message:'Lendo inventário em lotes.',checkpoint_id:9000000,
        processed_percentage:37.5,processed_objects:3,total_objects:8,percentage_lower_bound:false,
        progress_scope:'ENUMERATION',last_progress_at:'2026-12-08T12:00:00Z'}};
      openProjectExecutiveSummaryModal();
    }""")
    progress=content(page).locator('[data-source-preparation-percent]')
    assert progress.inner_text()=='Leitura processada: 37,50% (3/8 objs)'
    stamp=content(page).locator('[data-source-last-progress]')
    assert 'Último avanço registrado:' in stamp.inner_text() and '08/12/2026' in stamp.inner_text()
    assert 'checkpoint ID' not in content(page).locator('[data-source-preparation]').inner_text()
    page.evaluate("Object.assign(response.sources[0].summary.preparation,{processed_percentage:40.1234,processed_objects:4,total_objects:10,percentage_lower_bound:true})")
    page.clock.run_for(30_001)
    assert progress.inner_text()=='Leitura processada: ≥ 40,12% (4/10 objs)'
    page.evaluate("Object.assign(response.sources[0].summary.preparation,{processed_percentage:50,processed_objects:5,percentage_lower_bound:false,progress_scope:'PUBLICATION',phase:'BUILDING_INVENTORY',last_progress_at:'2026-12-08T12:10:00Z'})")
    page.clock.run_for(30_001)
    assert progress.inner_text()=='Leitura processada: 50,00% (5/10 objs)'
    assert page.evaluate("new Date('2026-12-08T12:10:00Z').toLocaleString(raijinLocale())") in stamp.inner_text()


def test_cached_point_is_preserved_and_blockers_removed_after_recovery(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""response={project_id:1,project_name:'Projeto um',state:'BLOCKED',message:'Discovery pendente.',
      read_model:{availability:'PREPARING'},preparation:{blocked_sources:[{source_id:18,source_name:'nova',reason_code:'DISCOVERY_NOT_COMPLETE'}]}}""")
    page.clock.run_for(30_001)
    assert content(page).locator('.metric').count()==7
    assert 'Última versão recebida preservada' in content(page).inner_text()
    assert 'Discovery ainda não concluído' in content(page).inner_text()
    page.evaluate('response=point(1,2)')
    page.clock.run_for(10_001)
    assert content(page).locator('[data-executive-blockers]').count()==0


def test_reopen_immediately_preserves_last_point_while_refreshing_and_on_failure(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""() => {
      closeProjectExecutiveSummaryModal();defer=true;
      window.opening=openProjectExecutiveSummaryModal();
    }""")
    assert content(page).locator('.metric').count() == 7
    assert 'Última versão recebida; verificando' in content(page).inner_text()
    assert 'Carregando resumo' not in content(page).inner_text()
    page.evaluate('pending.shift()(point(1,2));opening')
    assert 'Versão 2' in content(page).locator('[data-read-model-state]').get_attribute('data-popup-text')
    page.evaluate('defer=false;fail=true')
    page.clock.run_for(30_001)
    assert content(page).locator('.metric').count() == 7
    assert 'Última versão recebida preservada' in content(page).inner_text()
    assert content(page).locator('img').count() == 0
    page.evaluate('fail=false;response=point(1,3)')
    page.clock.run_for(30_001)
    assert 'Versão 3' in content(page).locator('[data-read-model-state]').get_attribute('data-popup-text')
    assert content(page).locator('[data-executive-read-status]').count() == 0


def test_unchanged_poll_preserves_dom_and_has_single_timer(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("document.querySelector('tbody tr').dataset.kept='yes'")
    page.clock.run_for(30_001)
    assert content(page).locator('tbody tr[data-kept=yes]').count() == 1
    assert page.evaluate('calls.length') == 2
    page.evaluate('closeProjectExecutiveSummaryModal()')
    page.clock.run_for(90_000)
    assert page.evaluate('calls.length') == 2


def scrollable_summary(page):
    shell=Path('app/static/index.html').read_text()
    page.add_style_tag(content='\n'.join(style for style in re.findall(r'<style[^>]*>(.*?)</style>',shell,re.S)
        if '.project-executive-summary-table-wrap{' in style))
    page.add_style_tag(content='''
      .project-executive-summary-table-wrap{width:520px;height:240px;max-height:240px;flex:none}
      .project-executive-summary-table{width:1300px;table-layout:fixed}
      .project-executive-summary-table td{height:48px;padding:4px;font-size:12px}
    ''')
    page.evaluate('''() => {
      response=point();response.source_count=60;
      response.sources=Array.from({length:60},(_,i)=>({source_id:i+1,source_name:'source '+(i+1),
        summary:{state:'AVAILABLE'},aws:{region:'sa-east-1',bucket_name:'bucket-'+i,bucket_files:100,bucket_size_bytes:1000},
        oci:{bucket_name:'dest-'+i,bucket_files:10,bucket_size_bytes:100},percentage:{size:10}}));
      for(const index of [2,16])response.sources[index].summary={state:'PREPARING',message:'Mensagem não exibida',preparation:{
        processed_percentage:10.3899,processed_objects:34351,total_objects:330640,percentage_lower_bound:true,
        progress_scope:'ENUMERATION',last_progress_at:'2026-12-09T05:11:02Z',
        performance:{phases:{ENUMERATION:{objects_per_second:800.986}}}}};
      return openProjectExecutiveSummaryModal();
    }''')
    return page.evaluate('''() => {
      const wrap=document.querySelector('.project-executive-summary-table-wrap');
      const row=wrap.querySelector('tr[data-source-id="25"]');
      wrap.scrollTop+=row.getBoundingClientRect().top-wrap.getBoundingClientRect().top-wrap.querySelector('thead').getBoundingClientRect().height+9;
      wrap.scrollLeft=150;
      return {top:wrap.scrollTop,left:wrap.scrollLeft,offset:row.getBoundingClientRect().top-wrap.getBoundingClientRect().top};
    }''')


def assert_reading_position(page,before):
    current=page.evaluate('''() => {
      const wrap=document.querySelector('.project-executive-summary-table-wrap');
      return {top:wrap.scrollTop,left:wrap.scrollLeft,
        offset:wrap.querySelector('tr[data-source-id="25"]').getBoundingClientRect().top-wrap.getBoundingClientRect().top};
    }''')
    assert current['top']>0
    assert current['left']==pytest.approx(before['left'],abs=1)
    assert current['offset']==pytest.approx(before['offset'],abs=1)
    return current


def test_progress_polls_keep_vertical_and_horizontal_reading_position(page):
    before=scrollable_summary(page)
    for step in range(1,4):
        page.evaluate('''step=>{
          response.sources[16].summary.preparation.processed_percentage=10+step;
          response.sources[16].summary.preparation.processed_objects+=100;
          response.sources[16].summary.preparation.performance.phases.ENUMERATION.objects_per_second+=1;
        }''',step)
        page.clock.run_for(30_001)
        assert_reading_position(page,before)
        assert f'{10+step},00%' in content(page).locator('tr[data-source-id="17"] [data-source-preparation-percent]').inner_text()
    assert page.evaluate('calls.length')==4


def test_publication_row_height_changes_and_membership_changes_keep_visible_source(page):
    before=scrollable_summary(page)
    page.evaluate('''() => {
      response.read_model.version=2;
      response.sources[2].summary={state:'AVAILABLE'};
    }''')
    page.clock.run_for(30_001)
    after=assert_reading_position(page,before)
    assert after['top']<before['top'],'The numeric offset must compensate shrinking rows above the visible source'
    page.evaluate('''() => {
      response.read_model.version=3;
      response.sources.splice(1,0,{...response.sources[0],source_id:101,source_name:'Nova source'});
    }''')
    page.clock.run_for(30_001)
    assert_reading_position(page,before)
    page.evaluate('response.sources=response.sources.filter(s=>s.source_id!==3);response.read_model.version=4')
    page.clock.run_for(30_001)
    assert_reading_position(page,before)


def test_refresh_error_and_recovery_do_not_reset_table_scroll(page):
    before=scrollable_summary(page)
    page.evaluate('fail=true')
    page.clock.run_for(30_001)
    assert_reading_position(page,before)
    assert 'Não foi possível atualizar' in content(page).inner_text()
    page.evaluate('fail=false;response.read_model.version=2')
    page.clock.run_for(30_001)
    assert_reading_position(page,before)


def test_switching_projects_does_not_inherit_other_project_scroll(page):
    scrollable_summary(page)
    page.evaluate('''() => {
      raijinSelectedProjectId=2;response.project_id=2;response.project_name='Projeto 2';
      return openProjectExecutiveSummaryModal();
    }''')
    wrap=content(page).locator('.project-executive-summary-table-wrap')
    assert wrap.evaluate('el=>el.scrollTop')==0
    assert wrap.evaluate('el=>el.scrollLeft')==0
    assert 'Projeto 2' in page.locator('#project-executive-summary-title').inner_text()


def test_project_switch_fences_late_response_and_bounds_cache(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""() => {
      defer=true;window.oldRequest=openProjectExecutiveSummaryModal();
      raijinSelectedProjectId=2;window.newRequest=openProjectExecutiveSummaryModal();
    }""")
    assert content(page).locator('.metric').count() == 0
    assert page.evaluate('calls[1].signal.aborted') is True
    page.evaluate('pending[1](point(2,22));newRequest')
    page.evaluate('pending[0](point(1,99));oldRequest')
    details = content(page).locator('[data-read-model-state]').get_attribute('data-popup-text')
    assert 'Versão 22' in details and 'Versão 99' not in details
    assert 'Projeto 2' in page.locator('#project-executive-summary-title').inner_text()
    page.evaluate('defer=false;raijinSelectedProjectId=3;response=point(3,3);openProjectExecutiveSummaryModal()')
    assert page.evaluate('executiveSummaryView.cache.size') == 2
    assert page.evaluate('executiveSummaryView.cache.has(1)') is False


def test_escape_or_generic_close_aborts_pending_read_and_stops_polling(page):
    page.evaluate("""() => {
      defer=true;window.opening=openProjectExecutiveSummaryModal();
      closeModal('#project-executive-summary-modal');
    }""")
    page.wait_for_function('calls[0].signal.aborted')
    page.evaluate('pending[0](point());opening')
    assert content(page).locator('.metric').count() == 0
    page.clock.run_for(90_000)
    assert page.evaluate('calls.length') == 1


def test_paused_or_preparing_refresh_never_erases_last_known_values(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""() => {
      preparing=true;
      window.api=async()=>({project_id:1,project_name:'Projeto um',state:'PAUSED',
        message:'Preparação pausada explicitamente.',read_model:{availability:'PREPARING'}});
    }""")
    page.clock.run_for(30_001)
    assert content(page).locator('.metric').count() == 7
    assert 'Preparação pausada explicitamente' in content(page).locator('.warning').inner_text()
