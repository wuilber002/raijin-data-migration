"""Real source modal: dated point, cancellation, preserved views and text parts."""
import json
import os
from pathlib import Path
import re

import pytest

from console_freshness_browser import install_freshness

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    start=html.index('<div id="source-completion-modal"')
    markup=html[start:html.index('<script',start)]
    script_start=html.index('<script>',start)+len('<script>')
    script=html[script_start:html.index('  (()=>{',script_start)]
    helpers=next(line for line in html.splitlines() if line.startswith('const modalStack=[];'))
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        current=browser.new_page(viewport={'width':1400,'height':1000})
        styles='\n'.join(re.findall(r'<style[^>]*>([\s\S]*?)</style>',html))
        current.set_content('<style>'+styles+'</style>'+markup)
        current.add_script_tag(content='''
          window.$=s=>document.querySelector(s);window.fmt=v=>String(v??0);window.bytes=fmt;window.duration=v=>`${v}s`;
          window.escape=v=>String(v).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
          window.raijinLocale=()=> 'pt-BR';window.say=()=>{};window.selectedSource='1';
          window.sources=[{id:1,name:'Source one'},{id:2,name:'Source two'}];
          window.calls=[];window.waiters=[];window.fail=false;window.delayed=false;
          window.reportFor=id=>({available:true,estimate_created_at:'2026-12-04T20:00:00+00:00',
            completion_publication:{protocol:1,source_id:Number(id),generation:'b'.repeat(32),source_version:3,
              sampled_at:'2026-12-04T20:00:00+00:00',computed_at:'2026-12-04T20:01:00+00:00'},
            read_model:{availability:'STALE',version:11,generation:'a'.repeat(32),reason_codes:['<img id=unsafe-note>']},
            throughput:{source_id:Number(id),limit_mbps:0,points:[{at:'2026-12-04T20:00:00+00:00',minimum_mbps:100,
              average_mbps:120,maximum_mbps:130,average_active_raijus:2,minimum_active_raijus:2,maximum_active_raijus:2,provenance:'MEASURED'}]},
            autoscaling:{curve:[{at:'2026-12-04T20:00:00+00:00',text_pages:{token:'signed-point',parts:2,chars:9000}}]}});
          window.api=(path,options={})=>{
            calls.push(path);if(window.fail)return Promise.reject(new Error('Falha temporária'));
            if(path.includes('/text?'))return Promise.resolve({body:'{"reason":"<img id=unsafe-text>"}',part:Number(new URL(path,'http://local').searchParams.get('part')),
              parts:2,chars:9000,generation:'b'.repeat(32)});
            const id=path.split('/')[3];if(window.delayed)return new Promise(resolve=>waiters.push({resolve,id,signal:options.signal}));
            return Promise.resolve(reportFor(id));
          };
        '''+helpers)
        current.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_freshness(current)
        current.add_script_tag(content=Path('app/static/source-completion-publication.js').read_text())
        current.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
        current.add_script_tag(content=script)
        yield current
        browser.close()


def test_real_modal_reads_only_on_demand_dates_stale_point_and_keeps_notice_in_flow(page,tmp_path):
    assert page.evaluate('calls')==[]
    page.evaluate('showSourceCompletion()')
    note=page.locator('.source-completion-publication-note')
    assert 'Relatório persistido' in note.inner_text()
    assert '2026-12-04T20:00:00+00:00' in note.locator('span.hint').first.get_attribute('data-popup-text')
    assert note.locator('span.hint').first.get_attribute('title') is None
    assert 'Desatualizado' in note.inner_text() and 'não representa necessariamente' in note.inner_text()
    assert note.evaluate('el=>getComputedStyle(el).position')=='static'
    assert page.locator('#unsafe-note').count()==0
    assert len(page.evaluate('calls'))==1
    page.set_viewport_size({'width':390,'height':844})
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.screenshot(path=str(tmp_path/'source-completion-mobile.png'),full_page=True)


def test_completion_metrics_relocalize_without_rereading(page):
    catalogs={key:json.loads(Path(f'app/static/locales/{key}.json').read_text()) for key in ('pt-BR','en-US')}
    page.evaluate(r"""async catalogs=>{
      window.locale='en-US';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      await showSourceCompletion();
    }""",catalogs)
    assert 'durable delivery evidence' in page.text_content('[data-result-metric=accepted]')
    assert 'configured link' in page.text_content('[data-result-metric=forecast]')
    page.evaluate("locale='pt-BR';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'evidência durável' in page.text_content('[data-result-metric=accepted]')
    assert page.evaluate('calls.length')==1


def test_open_source_publication_notice_changes_language_without_reading(page):
    page.evaluate("""async()=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      await showSourceCompletion();
      RaijinSourceCompletionPublication.publication({kind:'RESYNC'});
    }""")
    notice=page.locator('.source-completion-publication-note')
    assert 'Desatualizado' in notice.inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'last result retained' in notice.inner_text()
    assert 'publication may have changed' in notice.inner_text()
    assert notice.get_by_role('button',name='Refresh report').is_visible()
    assert page.evaluate('calls.length') == 1


def test_late_response_from_old_source_or_closed_modal_cannot_replace_new_view(page):
    page.evaluate('window.delayed=true;void showSourceCompletion()')
    assert page.evaluate('waiters.length')==1
    page.evaluate("selectedSource='2';document.dispatchEvent(new CustomEvent('raijin:source-changed',{detail:{sourceId:2}}));void showSourceCompletion()")
    assert page.evaluate('waiters[0].signal.aborted')
    page.evaluate('waiters[1].resolve(reportFor(2))')
    page.locator('.source-completion-publication-note').wait_for()
    page.evaluate('waiters[0].resolve({available:false,reason:"OLD SOURCE RESPONSE"})')
    assert 'Source two' in page.locator('#source-completion-title').inner_text()
    assert 'OLD SOURCE RESPONSE' not in page.locator('#source-completion-content').inner_text()
    page.evaluate('void showSourceCompletion()')
    page.wait_for_function('waiters.length===3')
    page.evaluate('closeModal("#source-completion-modal")')
    page.wait_for_function('waiters[2].signal.aborted')
    page.evaluate('waiters[2].resolve(reportFor(2))')
    assert page.locator('#source-completion-modal').is_hidden()


def test_texts_are_lazy_paged_and_provider_text_is_never_html(page):
    page.evaluate('showSourceCompletion()')
    assert len(page.evaluate('calls'))==1
    page.locator('.source-completion-texts > summary').click()
    row=page.locator('.source-completion-texts details')
    row.locator('summary').click()
    row.get_by_role('button',name='Ler primeira parte').click()
    assert 'Parte 1 / 2' in row.inner_text()
    assert '<img id=unsafe-text>' in row.locator('pre').inner_text()
    assert page.locator('#unsafe-text').count()==0
    assert len(page.evaluate('calls'))==2
    row.get_by_role('button',name='Próxima').click()
    assert 'Parte 2 / 2' in row.inner_text()
    assert row.get_by_role('button',name='Próxima').is_disabled()
    assert len(page.evaluate('calls'))==3


def test_final_chart_uses_the_series_in_the_opened_parent_without_another_request(page):
    page.evaluate('showSourceCompletion()')
    page.locator('.source-completion-details').first.locator('summary').click()
    page.get_by_role('button',name='Carregar gráfico de throughput e Raijus').click()
    assert page.locator('.throughput-chart').count()==1
    assert len(page.evaluate('calls'))==1
    assert '120' in page.locator('.throughput-footer').inner_text()


def test_publication_only_offers_reread_and_failed_manual_refresh_preserves_open_data(page):
    page.evaluate('showSourceCompletion()')
    page.locator('.source-completion-details').first.locator('summary').click()
    old=page.locator('#source-completion-content .source-completion-table').first.inner_text()
    page.evaluate("RaijinSourceCompletionPublication.publication({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-completion',source_id:1,version:12,generation:'a'.repeat(32)})")
    assert len(page.evaluate('calls'))==1
    assert 'mais nova' in page.locator('.source-completion-publication-note').inner_text()
    page.evaluate('window.fail=true')
    page.get_by_role('button',name='Atualizar relatório').click()
    assert page.locator('#source-completion-content .source-completion-table').first.inner_text()==old
    assert page.locator('.source-completion-details').first.get_attribute('open') is not None
    assert 'versão aberta preservada' in page.locator('.source-completion-publication-note').inner_text()
    page.evaluate('window.fail=false')
    page.get_by_role('button',name='Atualizar relatório').click()
    assert page.locator('.source-completion-details').first.get_attribute('open') is not None
    assert page.locator('.source-completion-publication-note').count()==1


@pytest.mark.parametrize('version,expected', [(11, False), (12, True)])
def test_source_notice_during_initial_read(page, version, expected):
    page.evaluate("()=>{delayed=true;window.pendingReport=showSourceCompletion()}")
    page.wait_for_function("waiters.length===1")
    page.evaluate("""version=>RaijinPublicationRefresh.refresh([2,1].map(source_id=>({
      kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-completion',source_id,
      version:source_id===1?version:99,generation:'a'.repeat(32)})),{view:'migrations',sourceId:1})""",version)
    page.evaluate("waiters[0].resolve(reportFor(1))")
    assert page.evaluate('pendingReport')
    assert ('mais nova' in page.locator('.source-completion-publication-note').inner_text()) == expected
    assert len(page.evaluate('calls')) == 1


def test_unknown_resync_offers_check_without_claiming_new_version(page):
    page.evaluate('showSourceCompletion()')
    page.evaluate("RaijinSourceCompletionPublication.publication({kind:'RESYNC'})")
    text=page.locator('.source-completion-publication-note').inner_text()
    assert 'pode ter mudado' in text
    assert 'Há uma publicação mais nova' not in text
    assert len(page.evaluate('calls'))==1


def test_managed_report_waits_retries_and_rejects_foreign_refresh(page):
    page.evaluate("""()=>{
      const report=reportFor(1);
      window.api=(path,options)=>{
        calls.push([path,options.managedRead,options.readTimeoutMs]);
        if(calls.length===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:1}};
        return calls.length===2?report:reportFor(2);
      };
      return showSourceCompletion()
    }""")
    assert page.evaluate('calls')==[['/api/sources/1/completion-statistics',True,0]]*2
    page.get_by_role('button',name='Atualizar relatório').click()
    assert 'versão aberta preservada' in page.locator('.source-completion-publication-note').inner_text()
    assert page.locator('.source-completion-table').count()>0


def test_legacy_response_adds_no_fake_persisted_provenance_and_loading_is_not_calculating(page):
    page.evaluate('window.delayed=true;void showSourceCompletion()')
    assert 'Consultando' in page.locator('#source-completion-content').inner_text()
    assert 'Calculando' not in page.locator('#source-completion-content').inner_text()
    page.evaluate('waiters[0].resolve({available:false,reason:"Legacy unavailable"})')
    page.get_by_text('Legacy unavailable',exact=True).wait_for()
    assert page.locator('.source-completion-publication-note').count()==0


def series_http(page,*,empty=False,initial_failure=False):
    page.evaluate('''() => {
      const report=window.reportFor;
      window.seriesData={...report(1).throughput,throughput_publication:{protocol:1,source_id:1,resolution:180,
        generation:'c'.repeat(32),sampled_at:'2026-12-04T20:00:00+00:00',computed_at:'2026-12-04T20:01:00+00:00'},
        read_model:{availability:'STALE',version:12,generation:'a'.repeat(32),reason_codes:['<img id=unsafe-series>']}};
      window.reportFor=id=>({...report(id),throughput:null,transfer:{observed_link_mbps:{samples:1}}});
      const original=window.api;
      window.api=(path,options)=>path.includes('/throughput-samples') ?
        (calls.push(path),window.fail ? Promise.reject(new Error('Falha temporária')) : Promise.resolve(seriesData)) : original(path,options);
    }''')
    if empty:page.evaluate('seriesData.points=[]')
    page.evaluate('showSourceCompletion()')
    if initial_failure:page.evaluate('window.fail=true')
    page.locator('.source-completion-details').first.locator('summary').click()
    page.get_by_role('button',name='Carregar gráfico de throughput e Raijus').click()
    page.locator('.source-throughput-load-status.error' if initial_failure else '.source-throughput-publication-note').wait_for()


def test_initial_series_read_failure_keeps_manual_retry_without_reopening_modal(page):
    series_http(page,initial_failure=True)
    button=page.get_by_role('button',name='Carregar gráfico de throughput e Raijus')
    assert button.is_enabled()
    assert page.locator('.source-throughput-load-status').count()==1
    assert page.locator('.throughput-chart').count()==0
    button.click()
    page.locator('.source-throughput-load-status.error').wait_for()
    assert button.is_enabled()
    assert page.locator('.source-throughput-load-status').count()==1
    page.evaluate('window.fail=false')
    button.click()
    page.locator('.source-throughput-publication-note').wait_for()
    assert page.locator('.throughput-chart').count()==1
    assert page.locator('.source-throughput-load-status').count()==0
    assert len(page.evaluate('calls'))==4


def test_chart_reads_one_published_series_dates_staleness_and_manual_refresh_keeps_failed_view(page,tmp_path):
    series_http(page)
    note=page.locator('.source-throughput-publication-note')
    assert 'Dados desatualizados' in note.inner_text() and 'Observado em' in note.inner_text()
    assert note.evaluate('el=>getComputedStyle(el).position')=='static'
    assert page.locator('#unsafe-series').count()==0
    assert len(page.evaluate('calls'))==2
    old=page.locator('.throughput-chart').inner_html()
    page.evaluate("RaijinPublicationRefresh.refresh([{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-throughput',source_id:1,version:13,generation:'a'.repeat(32)}],{view:'migrations',sourceId:1})")
    assert 'série mais nova' in note.inner_text()
    assert len(page.evaluate('calls'))==2
    page.evaluate('window.fail=true')
    note.get_by_role('button',name='Atualizar gráfico').click()
    page.get_by_text('Não foi possível atualizar; última série preservada.',exact=False).wait_for()
    assert page.locator('.throughput-chart').inner_html()==old
    assert note.get_by_role('button',name='Atualizar gráfico').is_enabled()
    page.evaluate('window.fail=false;seriesData.read_model.availability="AVAILABLE"')
    note.get_by_role('button',name='Atualizar gráfico').click()
    page.wait_for_function('!document.querySelector(".source-throughput-newer")')
    assert 'Desatualizado' not in note.inner_text()
    page.set_viewport_size({'width':390,'height':844})
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.screenshot(path=str(tmp_path/'source-throughput-mobile.png'),full_page=True)


def test_chart_publication_during_refresh_is_not_lost(page):
    series_http(page)
    page.evaluate("""()=>{window.api=path=>new Promise(resolve=>{calls.push(path);window.finishSeries=resolve})}""")
    page.get_by_role('button',name='Atualizar gráfico').click()
    page.wait_for_function("typeof finishSeries==='function'")
    page.evaluate("""()=>RaijinPublicationRefresh.refresh([13,12].map(version=>({
      kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-throughput',source_id:1,
      version,generation:'a'.repeat(32)})),{view:'migrations',sourceId:1})""")
    page.evaluate('finishSeries(seriesData)')
    page.wait_for_function('!document.querySelector(".source-throughput-load-status")')
    assert page.locator('.source-throughput-newer').count()==1
    assert len(page.evaluate('calls'))==3


def test_empty_published_series_keeps_provenance_and_refresh_without_inventing_points(page):
    series_http(page,empty=True)
    assert 'Não há amostras' in page.locator('#source-throughput-chart').inner_text()
    assert page.locator('.throughput-chart').count()==0
    assert page.locator('.source-throughput-publication-note').get_by_role('button',name='Atualizar gráfico').is_enabled()
