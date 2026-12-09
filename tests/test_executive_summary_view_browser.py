"""Real modal lifecycle with controlled clock/network; no external requests."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def page():
    pw = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    functions = shell[shell.index('  const executiveSummaryView='):
                      shell.index('  function closeProjectClosureModal()')]
    with pw.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page()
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
        page.add_script_tag(content=functions)
        yield page
        browser.close()


def content(page):
    return page.locator('#project-executive-summary-content')


def test_first_preparation_is_explicit_and_becomes_ready_without_reopening(page):
    page.evaluate('preparing=true;openProjectExecutiveSummaryModal()')
    assert 'Primeira preparação' in content(page).inner_text()
    assert content(page).locator('.metric').count() == 0
    assert not page.locator('#project-executive-summary-export').is_disabled()
    page.evaluate('preparing=false')
    page.clock.run_for(10_001)
    assert content(page).locator('.metric').count() == 6
    assert 'Versão 1' in content(page).inner_text()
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
    assert 'Preparando' in bad.inner_text() and 'Inventário em consolidação' in bad.inner_text()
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
    assert content(page).locator('.metric').count()==6
    assert content(page).locator('[data-executive-blockers]').count()==0


def test_source_checkpoint_progress_repaints_without_new_root_version_and_is_escaped(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].summary={state:'PREPARING',message:'Inventário em consolidação.',preparation:{
        phase:'ENUMERATING',message:'Lendo inventário em lotes.',checkpoint_id:900,
        last_progress_at:'2026-12-08T12:00:00Z'}};
      openProjectExecutiveSummaryModal();
    }""")
    progress=content(page).locator('[data-source-preparation]')
    assert 'checkpoint ID 900' in progress.inner_text()
    assert 'não é contagem nem percentual' in progress.inner_text() and 'Último avanço registrado' in progress.inner_text()
    assert 'Percentual processado: ainda indisponível' in progress.inner_text()
    page.evaluate("response.sources[0].summary.preparation={phase:'WAITING_PUBLICATION',message:'<img src=x onerror=alert(1)>',checkpoint_id:999}")
    page.clock.run_for(30_001)
    assert 'checkpoint ID 999' in progress.inner_text() and '<img' in progress.inner_text()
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
    assert '123,5 objetos/s' in line.inner_text() and 'espera acumulada: 42 s' in line.inner_text()
    assert 'reinícios da preparação: 0' in line.inner_text()
    page.evaluate('response.sources[0].summary.preparation.performance.phases.ENUMERATION.objects_per_second=250')
    page.clock.run_for(30_001)
    assert '250 objetos/s' in line.inner_text()
    page.evaluate('response.sources[0].summary.preparation.performance={phases:{}}')
    page.clock.run_for(30_001)
    assert line.count()==0


def test_last_turn_age_refreshes_on_unchanged_point_without_replacing_dom(page):
    page.evaluate("""() => {
      response=point();response.sources[0].source_id=17;
      response.sources[0].summary={state:'PREPARING',message:'Preparando.',preparation:{
        phase:'ENUMERATING',message:'Lendo inventário em lotes.',checkpoint_id:900,
        last_progress_at:'2026-12-08T12:00:00Z',last_turn_at:new Date(Date.now()-60_000).toISOString()}};
      openProjectExecutiveSummaryModal();
    }""")
    turn=content(page).locator('[data-source-last-turn]')
    assert 'há 1min' in turn.inner_text() and 'Rodízio por source' in turn.inner_text()
    page.evaluate("document.querySelector('[data-source-last-turn]').dataset.kept='yes'")
    page.clock.run_for(30_001)
    page.wait_for_function('calls.length>=2')
    page.clock.run_for(30_001)
    page.wait_for_function('calls.length>=3')
    assert 'há 2min' in turn.inner_text() and turn.get_attribute('data-kept')=='yes'
    assert '12:00' in content(page).locator('[data-source-preparation]').inner_text() or 'Último avanço registrado' in content(page).inner_text()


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
    assert progress.inner_text()=='Leitura processada: 37,50% (3 de 8 objetos).'
    stamp=content(page).locator('[data-source-last-progress]')
    assert 'Último avanço registrado:' in stamp.inner_text() and '08/12/2026' in stamp.inner_text()
    assert 'checkpoint ID' not in content(page).locator('[data-source-preparation]').inner_text()
    page.evaluate("Object.assign(response.sources[0].summary.preparation,{processed_percentage:40.1234,processed_objects:4,total_objects:10,percentage_lower_bound:true})")
    page.clock.run_for(30_001)
    assert '≥ 40,12%' in progress.inner_text() and 'contagem anterior indisponível' in progress.inner_text()
    page.evaluate("Object.assign(response.sources[0].summary.preparation,{processed_percentage:50,processed_objects:5,percentage_lower_bound:false,progress_scope:'PUBLICATION',phase:'BUILDING_INVENTORY',last_progress_at:'2026-12-08T12:10:00Z'})")
    page.clock.run_for(30_001)
    assert progress.inner_text()=='Publicação processada: 50,00% (5 de 10 objetos).'
    assert page.evaluate("new Date('2026-12-08T12:10:00Z').toLocaleString(raijinLocale())") in stamp.inner_text()


def test_cached_point_is_preserved_and_blockers_removed_after_recovery(page):
    page.evaluate('openProjectExecutiveSummaryModal()')
    page.evaluate("""response={project_id:1,project_name:'Projeto um',state:'BLOCKED',message:'Discovery pendente.',
      read_model:{availability:'PREPARING'},preparation:{blocked_sources:[{source_id:18,source_name:'nova',reason_code:'DISCOVERY_NOT_COMPLETE'}]}}""")
    page.clock.run_for(30_001)
    assert content(page).locator('.metric').count()==6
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
    assert content(page).locator('.metric').count() == 6
    assert 'Última versão recebida; verificando' in content(page).inner_text()
    assert 'Carregando resumo' not in content(page).inner_text()
    page.evaluate('pending.shift()(point(1,2));opening')
    assert 'Versão 2' in content(page).inner_text()
    page.evaluate('defer=false;fail=true')
    page.clock.run_for(30_001)
    assert content(page).locator('.metric').count() == 6
    assert 'Última versão recebida preservada' in content(page).inner_text()
    assert content(page).locator('img').count() == 0
    page.evaluate('fail=false;response=point(1,3)')
    page.clock.run_for(30_001)
    assert 'Versão 3' in content(page).inner_text()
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
    assert 'Versão 22' in content(page).inner_text() and 'Versão 99' not in content(page).inner_text()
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
    assert content(page).locator('.metric').count() == 6
    assert 'Preparação pausada explicitamente' in content(page).locator('.warning').inner_text()
