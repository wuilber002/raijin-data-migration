"""Real restore renderer, shared production styles, no server/cloud calls."""
import json
import os
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope='module')
def browser():
    pw = pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as p:
        current = p.chromium.launch(headless=True, args=['--no-sandbox'])
        yield current
        current.close()


def test_express_queue_tracks_batches_without_native_tooltips(browser):
    page = render(browser)
    catalogs={locale:json.loads((ROOT/f'app/static/locales/{locale}.json').read_text()) for locale in ('pt-BR','en-US')}
    page.evaluate(r"""catalogs=>{
      window.expressLocale='pt-BR';window.raijinLocale=()=>expressLocale;
      window.i18next={exists:key=>Object.hasOwn(catalogs[expressLocale],key)};
      window.t=(key,values={})=>(catalogs[expressLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""",catalogs)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    values = dict(objects=3, confirmed_objects=1, confirmed_bytes=12, bytes=48, bytes_percent=25,
                  failed_objects=1, failed_bytes=16, in_flight_objects=1, leased_objects=2, active_raijus=1)
    report = dict(values, state='READY', minimum_slack_seconds=100, budget_reason='OBSERVED',
                  published_at='2026-12-23T12:34:00Z',
                  observed_rates=dict(conservative=300, protected=100, free=200),
                  pipelines=[dict(values, configuration_id=42, batches=[dict(values, job_id=120,
                      decision=dict(wave_id=31, item_id=89, reason='INSUFFICIENT_SLACK',
                                    observed_at='2026-12-23T12:34:00Z'))])])
    show = 'express=>renderTransferQueue({waves: [], continuous_lane:{},express})'
    page.evaluate(show, report)
    details = page.locator('.lane-express')
    warning = page.locator('.lane-restore-risk')
    assert warning.count() == 0
    risk = dict(report, budget_reason='AT_RISK', minimum_slack_seconds=-12,
                critical_window=dict(window_expires_at='2026-12-23T15:00:00Z',
                                     cumulative_bytes=125, conservative_mbps=300))
    page.evaluate(show, dict(risk, pipelines=[]))
    assert warning.is_visible() and details.count() == 0
    assert 'Janela com menor folga' in warning.inner_text()
    assert '125 B' in warning.inner_text() and '300 Mbps' in warning.inner_text()
    partial = dict(risk, pipelines=[], risk_partial=True, observed_rates=None, minimum_slack_seconds=None)
    page.evaluate(show, partial)
    assert 'Só o volume conhecido' in warning.inner_text() and '125 B' in warning.inner_text()
    page.evaluate("expressLocale='en-US'")
    page.evaluate(show, partial)
    assert 'The known volume alone' in warning.inner_text() and '125 B' in warning.inner_text()
    page.evaluate(show, dict(partial, state='STALE', budget_reason='STALE_BUDGET'))
    assert not warning.count()
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, dict(state='LIMIT', budget_reason='AT_RISK'))
    assert 'volume conhecido' not in warning.inner_text()
    assert warning.is_visible() and details.count() == 0
    page.evaluate(show, risk)
    assert warning.is_visible() and not details.evaluate('el=>el.open')
    assert 'Restores em risco' in warning.inner_text()
    details.locator('summary').click()
    assert 'Lote #120' in details.inner_text() and '12 B / 48 B · 25%' in details.inner_text()
    assert 'Wave #31 · Item #89: Folga insuficiente para este arquivo' in details.inner_text()
    batch = report['pipelines'][0]['batches'][0]
    batch['recent_hold'] = batch['decision'].copy()
    batch['decision'] = dict(batch['decision'], item_id=90, reason='RESERVED')
    page.evaluate(show, report)
    assert 'Espera anterior' in details.inner_text() and 'Item #90' in details.inner_text()
    page.evaluate("expressLocale='en-US'")
    page.evaluate(show, report)
    assert 'Earlier hold' in details.inner_text() and 'Item #89' in details.inner_text()
    # A historical reservation can coexist with paused admission and an
    # active worker. Don't infer a pause from a hold or drop it on expiry.
    assert not details.locator('.express-hold').count()
    paused = dict(report, paused_wave_count=2, global_drain=True, pipelines=[
        dict(report['pipelines'][0], owner_holds=['PROJECT_DRAIN', 'SOURCE_PAUSED'],
             batches=[dict(batch, paused_wave_ids=[31, 35])])])
    page.evaluate(show, paused)
    assert 'Paused waves: 2' in details.locator('summary').inner_text()
    assert 'Global drain active' in details.locator('summary').inner_text()
    assert 'Project drain active' in details.inner_text() and 'Source paused' in details.inner_text()
    assert 'Paused waves: #31, #35' in details.locator('tbody tr').last.inner_text()
    assert 'Reservation confirmed' in details.inner_text() and details.evaluate('el=>el.open')
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, dict(paused, state='STALE', observed_rates=None))
    assert 'Waves pausadas: 2' in details.locator('summary').inner_text()
    assert 'Drenagem global ativa' in details.inner_text() and 'Origem pausada' in details.inner_text()
    assert 'Waves pausadas: #31, #35' in details.inner_text()
    assert 'último resumo' in details.inner_text()
    page.evaluate("expressLocale='en-US'")
    batch['decision']['item_id'] = 89
    page.evaluate(show, report)
    assert not details.locator('.express-hold').count()
    assert 'Earlier hold' not in details.inner_text()
    batch['decision']['reason'] = 'STANDARD_SOURCE_MISMATCH'
    page.evaluate(show, report)
    assert 'Verify the approved file' in details.inner_text() and 'No restore was requested' in details.inner_text()
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, report)
    assert 'Confira o arquivo aprovado' in details.inner_text() and 'Nenhum restore foi solicitado' in details.inner_text()
    page.evaluate("expressLocale='en-US'")
    batch['decision']['reason'] = 'BANDWIDTH_LIMIT_CHANGED'
    page.evaluate(show, report)
    assert 'new bandwidth limit' in details.inner_text()
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, report)
    assert 'novo limite de banda' in details.inner_text()
    assert details.locator('tbody tr').count() == 3
    stamp = details.locator('time.express-snapshot-stamp')
    assert 'Resumo publicado em:' in stamp.inner_text()
    assert stamp.get_attribute('datetime') == '2026-12-23T12:34:00.000Z'
    assert details.locator('[title]').count() == 0
    assert details.locator('th').all_text_contents()[-3:] == ['Arquivos em cópia i', 'Arquivos reservados i', 'Raijus ativos i']
    assert details.locator('tbody tr').first.locator('td').all_text_contents()[-4:] == ['1 · 16 B', '1', '2', '1']
    report['pipelines'][0]['batches'][0]['decision']['reason'] = 'MISSING_SAMPLES'
    page.evaluate(show, dict(report, minimum_slack_seconds=None, budget_reason='MISSING_SAMPLES'))
    assert 'Item #89: Medições insuficientes' in details.inner_text()
    assert 'A fila precisa de tráfego' in details.inner_text()
    assert 'sem reserva: 200 Mbps' in details.inner_text()
    assert 'não garante um Raiju livre' in details.locator('p [data-popup-text]').get_attribute('data-popup-text')
    page.evaluate(show, dict(report, state='STALE', minimum_slack_seconds=None, budget_reason='STALE_BUDGET', observed_rates=None))
    assert warning.count() == 0
    assert details.evaluate('el=>el.open') and 'folga indisponível' in details.inner_text()
    assert 'sem reserva' not in details.inner_text()
    assert 'Resumo publicado em:' in stamp.inner_text()
    assert details.locator('tbody tr').first.locator('td').last.inner_text() == '—'
    page.evaluate("expressLocale='en-US'")
    page.evaluate(show,risk)
    assert details.evaluate('el=>el.open')
    assert 'Restores at risk' in warning.inner_text()
    assert 'Tightest deadline' in warning.inner_text()
    pending = dict(risk, state='STALE', risk_recalculation_pending=True, observed_rates=None,
                   minimum_slack_seconds=None)
    page.evaluate(show, pending)
    assert 'awaiting consolidation' in warning.inner_text()
    assert details.locator('tbody tr').first.locator('td').last.inner_text() == '—'
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, pending)
    assert 'aguardando consolidação' in warning.inner_text()
    page.evaluate(show, dict(risk, risk_recalculation_pending=True, observed_rates=None))
    assert 'aguardando consolidação' in warning.inner_text()
    page.evaluate("expressLocale='en-US'")
    page.evaluate(show, risk)
    assert 'Batch #120' in details.inner_text()
    assert 'Snapshot published:' in stamp.inner_text()
    assert 'unreserved: 200 Mbps' in details.inner_text()
    assert details.locator('th').all_text_contents()[-3:] == ['Files copying i', 'Reserved files i', 'Active Raijus i']
    assert 'Do not add the two columns' in details.locator('.express-reservations-help').get_attribute('data-popup-text')
    missing = dict(report, failed_bytes=None, in_flight_objects=None, leased_objects=0, active_raijus=None)
    page.evaluate(show, missing)
    assert details.locator('tbody tr').first.locator('td').all_text_contents()[-4:] == ['1 · —', '—', '0', '—']
    page.evaluate(show, dict(state='READY', pipelines=[], budget_reason='MISSING_SAMPLES'))
    capacity = page.locator('.lane-express-capacity')
    assert 'Express capacity: Insufficient measurements' in capacity.inner_text()
    assert capacity.get_attribute('role') == 'status'
    page.evaluate("expressLocale='pt-BR'")
    page.evaluate(show, dict(state='READY', pipelines=[], budget_reason='NEW_INPUT'))
    assert 'Capacidade Express: Aguardando uma estimativa' in capacity.inner_text()
    page.evaluate(show, dict(state='PREPARING'))
    assert 'aguardando o primeiro resumo consolidado' in page.locator('.lane-express-point').inner_text()
    assert 'PREPARING' not in page.locator('.lane-express-point').inner_text()
    page.evaluate(show, dict(state='READY', pipelines=[], budget_reason='UNRECOGNIZED'))
    assert 'Motivo não confirmado' in capacity.inner_text()
    page.evaluate(show, None)
    assert details.count() == 0
    page.close()


def test_express_point_expires_in_place_without_another_response(browser):
    page = render(browser)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.evaluate("""() => {
      window.t=(key)=>key;window.expressTime=100;
      Object.defineProperty(performance,'now',{value:()=>expressTime});
      const original=window.setTimeout;
      window.setTimeout=(fn,delay,...args)=>delay===25?(window.expireExpress=fn,0):original(fn,delay,...args);
    }""")
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("""() => {
      window.expressQueueResponse={waves:[],continuous_lane:{},express:{
        state:'READY',budget_reason:'AT_RISK',minimum_slack_seconds:-12,budget_remaining_ms:25,
        budget_point:'generation:1:2026-12-23T12:00:00Z',
        observed_rates:{conservative:300,protected:300,free:0},
        confirmed_objects:0,objects:1,bytes:20,confirmed_bytes:0,bytes_percent:0,
        failed_objects:0,in_flight_objects:0,leased_objects:0,
        pipelines:[{configuration_id:1,batches:[],confirmed_objects:0,objects:1,
          bytes:20,confirmed_bytes:0,bytes_percent:0,failed_objects:0,in_flight_objects:0,leased_objects:0}]
      }};
      renderTransferQueue(expressQueueResponse);
    }""")
    summary = page.locator('.lane-express summary')
    summary.click()
    assert page.locator('.lane-restore-risk').is_visible()
    page.evaluate("expressTime=125;document.dispatchEvent(new Event('visibilitychange'))")
    assert page.locator('.lane-restore-risk').count() == 0
    assert page.locator('.lane-express[open] summary:focus').count() == 1
    assert 'expressQueue.stale' in summary.inner_text()
    assert page.locator('.lane-express p [data-popup-text]').count() == 0
    assert page.locator('.lane-express th [data-popup-text]').count() == 3
    page.evaluate('renderTransferQueue(JSON.parse(JSON.stringify(expressQueueResponse)))')
    assert page.locator('.lane-restore-risk').count() == 0
    page.evaluate("""() => {
      const fresh=JSON.parse(JSON.stringify(expressQueueResponse));
      fresh.express.budget_point='generation:2:2026-12-23T12:00:01Z';
      renderTransferQueue(fresh);
    }""")
    assert page.locator('.lane-restore-risk').is_visible()
    page.close()


def render(browser, width=1440, *, page=None, block_network=True, queue_formatters=False):
    page = page or browser.new_page(viewport={'width': width, 'height': 1000})
    if block_network:
        page.route('**/*', lambda route: route.abort())
    shell = (ROOT / 'app/static/index.html').read_text()
    page.set_content('<section class="card"><h2>Restores e transferência contínua</h2><div id="transfer-queue"></div></section>')
    for style in re.findall(r'<style[^>]*>(.*?)</style>', shell, re.S):
        page.add_style_tag(content=style)
    formatters = '\n'.join(line for line in shell.splitlines() if line.startswith(('const fmt =', 'const bytes ='))) if queue_formatters else '''
      const fmt=n=>Number(n).toLocaleString('pt-BR');
      const bytes=n=>`${n} B`;
    '''
    page.add_script_tag(content='''
      const $=selector=>document.querySelector(selector);
      window.raijinLocale=()=> 'pt-BR';
      const duration=n=>`${n}s`;
      const escape=value=>String(value??'').replaceAll('&','&amp;')
        .replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      let renderTransferQueue=()=>{};
      let addRestoreAvailabilityIndicators=()=>{};
      window.showQueuedRestore=id=>window.openedWave=id;
    ''' + formatters)
    catalogs = {locale: json.loads((ROOT / f'app/static/locales/{locale}.json').read_text())
                for locale in ('pt-BR', 'en-US')}
    page.evaluate(r"""catalogs=>{
      window.t=(key,values={})=>(catalogs[window.raijinLocale()][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)
    # The authoritative renderer and its state-help/planned-table decorator.
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    for name in ('waveMetricIcon','waveMetricBytes'):
        start=shell.index('  function '+name+'(')
        page.add_script_tag(content=shell[start:shell.index('\n',start)])
    for marker in ('  // Day-to-day operations are two independent flows.',
                   '    const renderQueueBase=renderTransferQueue;'):
        start = shell.index(marker)
        if marker.startswith('    const'):
            start = shell.rfind('  (()=>{', 0, start)
        page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    return page


def wave(**changes):
    result = dict(wave_id=109, wave_name='source-wave-109', status='RESTORING',
        operational_state='RESTORING', total_files=4, total_bytes=1000,
        restored_files=2, restored_bytes=600, transferred_files=1, transferred_bytes=200,
        failed_files=1, failed_bytes=50, restore=dict(requested_at='2026-12-05T00:00:00Z'))
    result.update(changes)
    return result


def test_wave_tooltip_shows_own_project_source_and_wave(browser):
    page = render(browser)
    page.add_style_tag(content=(ROOT / 'app/static/button-tooltips.css').read_text())
    page.add_script_tag(content=(ROOT / 'app/static/button-tooltips.js').read_text())
    page.evaluate('waves=>renderTransferQueue({waves})', [wave(project_name='Projeto A', source_name='sample')])
    page.locator('.queue-wave-link').hover()
    assert page.locator('.raijin-button-tooltip-title').inner_text() == 'Projeto: Projeto A'
    assert page.locator('.raijin-button-tooltip-body').inner_text() == 'Source: sample\nWave: (109) source-wave-109'
    page.close()


def test_partial_wave_does_not_fabricate_counts_sizes_or_progress(browser):
    page=render(browser)
    data=wave(total_files=None,restored_files=0,transferred_files=0,
              restored_bytes=None,failed_files=0,failed_bytes=0)
    del data['transferred_bytes']
    page.evaluate('waves=>renderTransferQueue({waves,restore_monitor:true})',[data])
    cells=page.locator('.restore-operation tbody td')
    assert cells.nth(3).inner_text()=='—\n1.000,00 B'
    assert cells.nth(4).inner_text()=='0\n—'
    assert cells.nth(5).inner_text()=='0\n—'
    assert cells.nth(6).inner_text()=='0\n0,00 B'
    assert cells.last.inner_text()=='—\n—'
    page.close()


def test_failed_wave_badge_is_red_with_white_text(browser):
    page = render(browser)
    page.add_script_tag(path='app/static/priority-badge.js')
    page.evaluate('waves=>renderTransferQueue({waves,restore_monitor:true})', [
        wave(wave_id=55, status='FAILED', operational_state='FAILED', express_p0=True, express_configuration_id=42),
        wave(wave_id=67, status='PAUSED', operational_state='PAUSED'),
    ])
    crown = page.locator('.restore-operation .p0-crown')
    assert crown.count() == 1
    assert crown.get_attribute('data-popup-text') == 'P0 — Prioridade Express · Configuração #42'
    assert crown.evaluate('el=>getComputedStyle(el).color') == 'rgb(255, 215, 0)'
    assert not crown.locator('title').count()
    page.evaluate("""() => {
        window.raijinLocale=()=> 'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert crown.get_attribute('aria-label') == 'P0 — Express priority · Configuration #42'
    badges = page.locator('.restore-operation tbody tr .queue-state')
    assert badges.nth(0).inner_text() == 'FAILED'
    assert badges.nth(0).evaluate('el=>getComputedStyle(el).backgroundColor') == 'rgb(153, 27, 27)'
    assert badges.nth(0).evaluate('el=>getComputedStyle(el).color') == 'rgb(255, 255, 255)'
    assert 'status-neutral' in badges.nth(1).get_attribute('class')
    page.close()


@pytest.mark.parametrize('locale', ['en-US', 'pt-BR'])
def test_monitor_badges_match_state_legend_colors_for_persisted_states(browser, locale):
    page = render(browser)
    try:
        states = ['RESTORE_SCHEDULED', 'RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED',
                  'RESTORING', 'RESTORE_DRAINING', 'RESTORED', 'TRANSFER_DRAINING',
                  'RESTORE_REAPPROVAL_REQUIRED', 'RESTORE_REQUEST_FAILED', 'PAUSED']
        page.evaluate('''({locale, waves})=>{
          window.raijinLocale=()=>locale;
          renderTransferQueue({waves, restore_monitor:true});
        }''', dict(locale=locale, waves=[wave(wave_id=i+100, status=state, operational_state=state)
                                         for i,state in enumerate(states)]))
        badges = page.locator('.restore-operation tbody .queue-state')
        colors = page.evaluate('''()=>{
          const help=[...document.querySelectorAll('.restore-operation th .help')]
            .find(node=>node.dataset.richHelp?.includes('restore-state-tooltip-grid'));
          const legend=document.createElement('div');
          legend.innerHTML=help.dataset.richHelp;
          document.body.append(legend);
          const palette=node=>{const style=getComputedStyle(node);return [style.backgroundColor,style.borderColor,style.color]};
          const expected=[...legend.querySelectorAll('.status-tooltip-tag')].map(palette);
          const actual=[...document.querySelectorAll('.restore-operation tbody .queue-state')].map(palette);
          return {expected,actual};
        }''')
        assert len(colors['expected']) == len(states)
        assert colors['actual'] == colors['expected']
        assert badges.nth(4).inner_text().replace('\n', ' ') == 'RESTORE + TRANSFER'
        assert 'status-waiting' in badges.nth(2).get_attribute('class')
        assert 'status-completed' in badges.nth(5).get_attribute('class')
    finally:
        page.close()


def test_lane_tiers_are_scoped_centered_and_removed_on_refresh(browser):
    page = render(browser)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("""() => renderTransferQueue({waves: [], continuous_lane: {
      tier_totals: {
        available:{GLACIER:{objects:2,bytes:100},STANDARD:{objects:1,bytes:0}},
        leased:{STANDARD:{objects:2,bytes:10}},
        retry:{DEEP_ARCHIVE:{objects:4,bytes:300}},
        active:{STANDARD:{objects:1,bytes:5}}
      }
    }})""")
    assert page.locator('.lane-flow-step.waiting svg').count()==0
    assert page.locator('.lane-flow-step.retry svg').get_attribute('aria-label')=='S3 DEEP_ARCHIVE'
    assert 'Arquivos: 1' in page.locator('.lane-flow-step.copying svg').get_attribute('data-rich-help')
    icons = page.locator('.lane-flow-step.ready .s3-tier-icon')
    assert icons.count()==2 and 'Tamanho: 0 B' in icons.last.get_attribute('data-rich-help')
    left, right = icons.first.bounding_box(), icons.last.bounding_box()
    card = page.locator('.lane-flow-step.ready').bounding_box()
    assert right['x']-left['x']-left['width']==4
    assert abs(left['x']+right['x']+right['width']-2*card['x']-card['width'])<2
    assert left['y']==page.locator('.lane-flow-step.copying svg').bounding_box()['y']
    page.evaluate('renderTransferQueue({waves: [],continuous_lane:{}})')
    assert page.locator('.lane-tier-icons').count()==0
    page.close()


def test_raiju_cards_stay_visible_and_source_summary_survives_refresh(browser):
    page = render(browser, width=1470, queue_formatters=True)
    page.add_script_tag(path=str(ROOT/'app/static/priority-badge.js'))
    shell = (ROOT/'app/static/index.html').read_text()
    page.evaluate("""()=>document.body.insertAdjacentHTML('afterbegin',
      '<section class="card raikou-shin-domain"><div id="activity"></div></section>')""")
    for marker in ("(()=>{const tooltip=document.createElement('div');tooltip.className='raijin-tooltip",
                   '  // The queue is a source-wide flow.', '  // Keep each Raikō service card compact:'):
        start = shell.index(marker)
        page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("""()=>{
      window.data={waves:[],continuous_lane:{active_items:8,worker_capacity:11,idle_workers:3,
        runtime_control:{target_workers:8,effective_worker_cap:8},
        copying_sources:[{project_name:'Study',source_name:'Lab <A>',files:6},
                         {project_name:'Other',source_name:'Lab <A>',files:2}],
        workers:Array.from({length:8},(_,i)=>({slot:i+1,state:'TRANSFERRING',source_name:'Lab <A>',
          wave_id:i<6?31:32,wave_name:'batch "one"',object_key:'file',
          progress_bytes:Math.round(37.19*2**30),total_bytes:Math.round(40.62*2**30),
          source_id:i<6?123:45,rate_mbps:286.33,
          priority_band:['CRITICAL','URGENT','ELEVATED'][i]||'NORMAL'}))}};
      renderTransferQueue(data);
    }""")
    panel = page.locator('.raikou-shin-domain .raiju-progress')
    cards = panel.locator('.raiju-card')
    summary = panel.locator('.lane-raijus')
    assert page.locator('.raikou-shin-domain .queue-lane-details').count() == 1
    assert page.locator('.queue-lane-details .lane-dispatches + .raiju-progress').count() == 1
    assert '8 em cópia agora · 3 livres' in summary.inner_text()
    assert 'teto seguro 11' in page.locator('.lane-flow-step.copying').inner_text()
    assert panel.locator('li').first.is_visible() and cards.first.is_visible()
    assert panel.locator('.raiju-sources:last-child h5').inner_text() == 'Origens em cópia'
    assert cards.locator('.raiju-wave-id').all_inner_texts() == ['#31']*6 + ['#32']*2
    assert cards.first.locator('.raiju-wave-id').get_attribute('data-popup-text') == 'Onda #31'
    assert cards.evaluate_all("els=>els.slice(0,4).map(el=>getComputedStyle(el).borderTopColor)") == [
        'rgb(248, 113, 113)', 'rgb(251, 146, 60)', 'rgb(250, 204, 21)', 'rgb(129, 140, 248)']
    assert panel.locator('.copying').count() == 8 and panel.locator('.idle').count() == 3
    page.evaluate("""() => {
        data.continuous_lane.workers[0].express_p0=true;
        renderTransferQueue(data);
    }""")
    assert cards.locator('.p0-crown').count() == 1
    assert cards.first.evaluate('e=>getComputedStyle(e).borderTopColor') == 'rgb(255, 215, 0)'
    assert 'CRÍTICA' in cards.first.inner_text()
    page.evaluate('delete data.continuous_lane.workers[0].express_p0; renderTransferQueue(data)')
    assert not cards.locator('.p0-crown').count()
    assert cards.first.evaluate('e=>getComputedStyle(e).borderTopColor') == 'rgb(248, 113, 113)'
    assert cards.last.inner_text() == 'Raiju 11'
    assert cards.last.locator('.raiju-placeholder[aria-hidden=true] svg').count() == 4
    assert cards.evaluate_all("""cards=>{
        const active = [...cards[0].querySelectorAll('.raiju-stat svg')];
        return cards.filter(card=>card.classList.contains('idle')).every(card=>
          [...card.querySelectorAll('.raiju-placeholder')].every((row,i)=>
            Math.abs(row.querySelector('svg').getBoundingClientRect().y-active[i].getBoundingClientRect().y)<1 &&
            row.clientHeight<=Math.ceil(active[i].getBoundingClientRect().height)));
    }""")
    assert cards.last.locator('.raiju-placeholder').evaluate_all(r"""rows=>rows.every(row=>{
        const color=getComputedStyle(row.querySelector('svg')).color.match(/\d+/g);
        return new Set(color).size===1 && getComputedStyle(row,'::after').filter.startsWith('blur(');
    })""")
    idle_icon = cards.last.locator('.help')
    assert panel.locator('.idle .help').count() == 3
    assert idle_icon.evaluate("""el => {
        const style = getComputedStyle(el);
        return style.color === getComputedStyle(el.closest('.idle')).color &&
               style.borderColor === style.color;
    }""")
    assert cards.last.evaluate(r"""card => {
        const color = getComputedStyle(card).backgroundColor.match(/\d+/g);
        return new Set(color).size === 1;
    }""")
    assert cards.first.locator('.raiju-stat').all_inner_texts() == ['CRÍTICA','37,19 GB','40,62 GB','286,33 Mbps']
    assert cards.first.bounding_box()['y'] == cards.last.bounding_box()['y']
    assert cards.first.locator('.raiju-stat').evaluate_all("""rows => rows.every(
        row => row.clientHeight <= Math.ceil(parseFloat(getComputedStyle(row).lineHeight)) + 1
    )""")
    icon = cards.first.locator('.help')
    icon.hover()
    popup = page.locator('#raijin-context-tooltip')
    popup.wait_for(state='visible',timeout=3000)
    assert 'Origem: Lab <A>' in popup.inner_text() and 'Wave #31: batch "one"' in popup.inner_text()
    assert not icon.get_attribute('title')
    idle_icon.hover()
    assert popup.inner_text() == 'Raiju 11: Ocioso'
    assert not idle_icon.get_attribute('title')
    icon.hover()
    assert 'Wave #31' in popup.inner_text()
    # The pointer can enter the replacement icon on the next animation frame.
    assert page.evaluate("""()=>{
        renderTransferQueue(data);
        return document.querySelector('#raijin-context-tooltip').classList.contains('hidden');
    }""")
    assert panel.locator('li').all_text_contents() == ['Study - Lab <A>: 6', 'Other - Lab <A>: 2']
    role = page.locator('#transfer-queue .raiju-role-tag')
    assert not role.get_attribute('title')
    role.hover()
    assert 'O Raiju copia os arquivos para o destino.' in popup.inner_text()
    page.mouse.move(0, 0)
    page.evaluate("window.raijinLocale=()=> 'en-US';renderTransferQueue(data)")
    assert panel.count() == 1 and panel.locator('li').first.is_visible()
    assert '8 copying now · 3 free' in summary.inner_text()
    assert cards.first.locator('.raiju-wave-id').get_attribute('data-popup-text') == 'Wave #31'
    assert panel.locator('.raiju-sources h5').inner_text() == 'Active sources'
    assert 'safe limit 11' in page.locator('.lane-flow-step.copying').inner_text()
    role.focus()
    assert 'Raiju copies files to the destination.' in popup.inner_text()
    icon.focus()
    assert 'Source: Lab <A>' in popup.inner_text()
    assert cards.first.locator('.raiju-stat').all_inner_texts() == ['CRITICAL','37.19 GB','40.62 GB','286.33 Mbps']
    page.mouse.move(0, 0)
    assert popup.is_visible()
    # At the reference desktop width the source summary fills the six
    # remaining columns beside the second row of idle workers.
    page.set_viewport_size({'width':1458,'height':900})
    page.evaluate("""renderTransferQueue({waves:[],continuous_lane:{...data.continuous_lane,
        worker_capacity:16,active_items:5,idle_workers:11,
        workers:data.continuous_lane.workers.slice(0,5),
        copying_sources:[{project_name:'Study',source_name:'Lab',files:5}]}})""")
    assert '5 copying now · 11 free' in summary.inner_text()
    assert panel.locator('.idle').count() == 11
    assert panel.locator('.raiju-sources li').text_content() == 'Study - Lab: 5'
    assert panel.locator('.raiju-sources li').evaluate("""row=>
        Math.abs(row.firstElementChild.getBoundingClientRect().top -
                 row.lastElementChild.getBoundingClientRect().top)<2""")
    assert panel.locator('.raiju-grid').evaluate("""grid=>{
        const boxes=[...grid.children].map(el=>el.getBoundingClientRect());
        const sources=boxes.pop();
        return boxes.length===16 && boxes.every((box,i)=>
            box.width===boxes[0].width && box.height===boxes[0].height &&
            box.x===boxes[i%11].x && box.y===boxes[i<11?0:11].y) &&
            sources.y>boxes[0].y && sources.y===boxes[11].y &&
            sources.x===boxes[5].x && Math.abs(sources.right-boxes[10].right)<1;
    }""")
    page.evaluate("""renderTransferQueue(window.largeRateSnapshot={waves:[],continuous_lane:{...data.continuous_lane,
        worker_capacity:16,active_items:12,idle_workers:4,
        workers:Array.from({length:12},(_,i)=>({...data.continuous_lane.workers[i%8],slot:i+1,
          wave_id:i===11?12345:123,rate_mbps:[1431.65,10435.68,123456.78][i%3]})),
        copying_sources:Array.from({length:12},(_,i)=>({
          project_name:'Project',source_name:'source-'+i+'x'.repeat(55),files:1}))}})""")
    sources = panel.locator('.raiju-sources')
    assert sources.bounding_box()['y'] == cards.last.bounding_box()['y']
    assert sources.bounding_box()['width'] > 4 * cards.last.bounding_box()['width']
    assert cards.locator('.raiju-wave-id').evaluate_all("""ids=>ids.every(id=>
        Math.abs(id.getBoundingClientRect().y-id.parentElement.querySelector('.help').getBoundingClientRect().y)<3)""")
    for width in (1470, 1458, 1024, 390):
        page.set_viewport_size({'width':width,'height':900})
        for locale, speed in [('pt-BR','10.435,68 Mbps'), ('en-US','10,435.68 Mbps')]:
            page.evaluate("""locale=>{
                window.raijinLocale=()=>locale;
                renderTransferQueue(window.largeRateSnapshot);
            }""", locale)
            assert cards.nth(1).locator('.raiju-stat').last.inner_text() == speed
            assert cards.locator('.raiju-stat').evaluate_all("""rows=>rows.every(row=>
                row.scrollWidth<=row.clientWidth+1 && row.offsetHeight<=16)"""), (width, locale)
        assert cards.evaluate_all("""cards=>{
          const boxes=cards.map(card=>card.getBoundingClientRect());
          const firstRow=boxes.filter(box=>box.y===boxes[0].y);
          return boxes.every((box,i)=>box.width===boxes[0].width && box.height===boxes[0].height &&
            box.x===firstRow[i%firstRow.length].x);
        }"""), width
        assert sources.locator('li').count() == 12
        assert panel.evaluate("""p=>[p,...p.querySelectorAll('.raiju-sources,.raiju-card,li')].every(
          el=>el.scrollWidth<=el.clientWidth+1 && el.scrollHeight<=el.clientHeight+1)""")
    page.evaluate("""renderTransferQueue({waves:[],continuous_lane:{
        worker_capacity:11,active_items:0,workers:[],copying_sources:[]}})""")
    assert popup.is_hidden()
    assert not panel.locator('li').count()
    assert 'No Raiju is copying right now.' in panel.inner_text()
    cards.first.locator('.help').focus()
    assert popup.inner_text() == 'Raiju 1: Idle'
    page.set_viewport_size({'width':390,'height':900})
    assert panel.evaluate('p=>p.scrollWidth<=p.clientWidth')
    assert panel.locator('.idle').count()==11 and not panel.locator('.raiju-stat').count()
    assert '0 copying now · 11 free' in summary.inner_text()
    page.evaluate("""window.raijinLocale=()=> 'pt-BR';
        renderTransferQueue({waves:[],continuous_lane:{...data.continuous_lane,
            worker_capacity:9,idle_workers:1}})""")
    assert summary.inner_text().endswith('8 em cópia agora · 1 livre')
    assert panel.evaluate('p=>p.scrollWidth<=p.clientWidth')
    page.close()


def test_raiju_partial_snapshot_keeps_slots_and_distinguishes_missing_details_from_idle(browser):
    page = render(browser, queue_formatters=True)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("""()=>{
      window.partial={waves:[],continuous_lane:{
        worker_capacity:4, active_items:3, idle_workers:1,
        copying_sources:[{project_name:'Study',source_name:'Lab',files:3}],
        workers:[{slot:3,state:'TRANSFERRING',wave_id:7,source_name:'Lab',wave_name:'Third',
                  progress_bytes:0,total_bytes:1024,rate_mbps:0,priority_band:'NORMAL'},
                 {slot:1,state:'TRANSFERRING',wave_id:5,source_name:'Lab',wave_name:'First'}]}};
      renderTransferQueue(partial);
    }""")
    panel = page.locator('.raiju-progress')
    cards = panel.locator('.raiju-card')
    assert cards.locator('b').all_text_contents() == ['Raiju 1#5', 'Raiju 2', 'Raiju 3#7', 'Raiju 4']
    assert '3 em cópia agora · 1 livre' in panel.locator('.lane-raijus').inner_text()
    assert panel.locator('.idle').all_inner_texts() == ['Raiju 4']
    assert 'First' in cards.first.locator('.help').get_attribute('data-popup-text')
    assert 'indisponíveis' in cards.nth(1).inner_text()
    assert cards.nth(2).locator('.raiju-stat').all_inner_texts() == ['NORMAL', '0 B', '1 KB', '0 Mbps']
    assert panel.locator('li').text_content() == 'Study - Lab: 3'
    page.evaluate("window.raijinLocale=()=> 'en-US';renderTransferQueue(partial)")
    assert 'Details unavailable' in cards.nth(1).inner_text()
    assert 'Third' in cards.nth(2).locator('.help').get_attribute('data-popup-text')
    page.evaluate("""partial.continuous_lane.workers.push({slot:2,state:'TRANSFERRING',wave_name:'Second'});
        renderTransferQueue(partial)""")
    assert 'Second' in cards.nth(1).locator('.help').get_attribute('data-popup-text')
    assert panel.locator('.copying').count() == 3
    assert 'Details unavailable' not in panel.inner_text()
    page.evaluate("renderTransferQueue({waves:[],continuous_lane:{worker_capacity:0,active_items:2,workers:[]}})")
    assert not cards.count() and 'not available' in panel.inner_text()
    page.close()


def test_lane_localizes_counts_status_and_helps_in_both_languages(browser):
    page = render(browser)
    shell = (ROOT/'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate('''()=>{
      window.payload={waves:[],continuous_lane:{
        available_items:2, retry_items:1, failed_items:3,
        next_decision:{state:'READY_FOR_DISPATCH',reason:'FIFO work elevated only by age, availability and source order'},
        workers:[{slot:1,state:'TRANSFERRING',object_key:'literal/arquivo.zip'}]}};
      window.raijinLocale=()=> 'en-US';
      renderTransferQueue(payload);
    }''')
    assert '2 restored objects ready to dispatch' in page.locator('.lane-flow-step.ready').inner_text()
    decision = page.locator('.lane-decision')
    assert 'Next eligible file' in decision.inner_text()
    page.evaluate("""Object.assign(payload.continuous_lane.next_decision,{
        priority_band:'CRITICAL',priority_score:100,size_bytes:123,
        reason:'Deadline is inside transfer, retry and operational reserve'});renderTransferQueue(payload)""")
    assert 'File size: 123 B' in decision.inner_text()
    assert 'Deadline at risk' in decision.inner_text()
    assert decision.locator('.dispatch-priority').inner_text() == 'CRITICAL · Priority 100'
    assert decision.evaluate("""el=>getComputedStyle(el).borderLeftColor===
      getComputedStyle(el.querySelector('.dispatch-priority')).color""")
    help_icon = page.locator('.lane-flow-step.retry .help')
    assert 'Orange:' in help_icon.get_attribute('data-popup-text')
    assert 'literal/arquivo.zip' in page.locator('.raiju-card .help').get_attribute('data-popup-text')
    page.evaluate("window.raijinLocale=()=> 'pt-BR';renderTransferQueue(payload)")
    assert '2 objetos restaurados e prontos para despacho' in page.locator('.lane-flow-step.ready').inner_text()
    assert 'Prazo em risco' in decision.inner_text()
    assert 'Laranja:' in help_icon.get_attribute('data-popup-text')
    page.close()


def test_unavailable_next_decision_does_not_claim_the_queue_is_empty(browser):
    page = render(browser)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate('''() => renderTransferQueue({waves: [], continuous_lane: {
      available_items: 3, available_bytes: 100, next_decision: {state: 'UNAVAILABLE'}
    }})''')
    assert 'Próxima decisão temporariamente indisponível' in page.locator('.lane-decision').inner_text()
    assert 'não indica interrupção' in page.locator('.lane-decision').inner_text()
    assert '3 objetos' in page.locator('.lane-flow-step.ready').inner_text()
    page.close()


def test_retry_drilldown_filters_paginated_current_files_without_polling(browser):
    page = render(browser)
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  // The queue is a source-wide flow.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    start = shell.index('<section id="transfer-retry-report"')
    page.locator('body').evaluate('(body, html)=>body.insertAdjacentHTML("beforeend",html)',
                                  shell[start:shell.index('</section>', start) + len('</section>')])
    page.add_style_tag(path=ROOT / 'app/static/list-pagination.css')
    page.add_style_tag(content='.transfer-retry-table{--raijin-page-height:240px}.transfer-retry-table tbody tr{height:50px}')
    page.add_script_tag(path=ROOT / 'app/static/list-pagination.js')
    page.add_script_tag(path=ROOT / 'app/static/transfer-retry-report.js')
    catalogs = {locale: json.loads((ROOT / f'app/static/locales/{locale}.json').read_text())
                for locale in ('pt-BR', 'en-US')}
    page.evaluate(r"""catalogs=>{
      window.retryLocale='pt-BR';window.raijinLocale=()=>retryLocale;
      window.t=(key,values={})=>(catalogs[retryLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.openModal=id=>document.querySelector(id).classList.remove('hidden');
      window.closeModal=id=>{
        const modal=document.querySelector(id);modal.classList.add('hidden');
        modal.dispatchEvent(new Event('raijin:modal-closed'));
      };
      window.retryCalls=[];
      window.api=async(path,{signal})=>{
        retryCalls.push({path,signal});
        if(window.failRetry)throw Error('offline');
        const rows=n=>Array.from({length:n},(_,i)=>({id:i+1,object_key:'<file '+i+'>',source_name:'source',wave_id:18,size_bytes:100}));
        return {as_of:'2026-12-24T12:00:00Z',groups:[
          {reason:'TIMEOUT',bytes:1100,files:rows(11)},
          {reason:'MEASUREMENT_WINDOW_SHORT',bytes:100,files:rows(1)},
          {reason:'LEASE_EXPIRED',bytes:100,files:rows(1)}
        ]};
      };
      renderTransferQueue({waves:[],continuous_lane:{retry_items:13,retry_bytes:1300}});
    }""", catalogs)
    assert page.evaluate('retryCalls.length') == 0
    page.get_by_role('button', name='Ver motivos').click()
    modal = page.get_by_role('dialog')
    first_count = modal.locator('tbody tr').count()
    assert 1 < first_count < 10
    viewport = modal.locator('.transfer-retry-table')
    height = viewport.bounding_box()['height']
    assert modal.get_by_text('<file 0>', exact=True).is_visible()
    modal.get_by_role('button', name='Próxima página').click()
    assert modal.get_by_text(f'<file {first_count}>', exact=True).is_visible()
    assert viewport.bounding_box()['height'] == height
    assert viewport.evaluate('node=>node.scrollHeight<=node.clientHeight')
    modal.locator('select').select_option('LEASE_EXPIRED')
    assert modal.locator('tbody tr').count() == 1
    assert 'Reserva do worker expirou' in modal.locator('tbody').inner_text()
    assert 'Aguardando nova medição de capacidade' in modal.locator('select').text_content()
    assert page.evaluate('retryCalls.map(call=>call.path)') == ['/api/transfer-queue/retries']
    page.evaluate("retryLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'));window.failRetry=true")
    assert 'Worker lease expired' in modal.locator('tbody').inner_text()
    assert 'Waiting for a fresh capacity measurement' in modal.locator('select').text_content()
    modal.get_by_role('button', name='Refresh').click()
    assert modal.get_by_text('Could not refresh.', exact=False).is_visible()
    assert modal.locator('tbody tr').count() == 1
    modal.get_by_role('button', name='Close').click()
    assert not modal.is_visible()
    page.close()


def test_metrics_have_aligned_baselines_icons_and_numeric_stage_totals(browser, tmp_path):
    page = render(browser)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.evaluate('waves=>renderTransferQueue({waves})', [wave()])
    panel = page.locator('.restore-operation')
    assert panel.locator('h3').inner_text().replace(' i', '').strip() == 'Acompanhamento de waves'
    assert panel.locator('table').count() == 1
    assert [text.replace(' i', '').strip() for text in panel.locator('th').all_text_contents()] == [
        'Wave', 'Estado', '', 'Totais', 'Restore', 'Transfer', 'Failure', 'Progresso']
    row = panel.locator('tbody tr').first
    values = [cell.inner_text() for cell in row.locator('td').all()]
    assert values[3:] == ['4\n1.000,00 B', '2\n600,00 B', '1\n200,00 B', '1\n50,00 B', '25,0%\n20,0%']
    assert row.locator('svg[fill="none"][aria-hidden="true"]').count() == 2
    assert 'Entrega confirmada no OCI' in panel.locator('th').last.locator('.help').get_attribute('data-help')
    page.locator('.queue-wave-link').click()
    assert page.evaluate('openedWave') == 109
    boxes = row.locator('.queue-metric-line').evaluate_all('items=>items.map(el=>({y:el.getBoundingClientRect().y,h:el.getBoundingClientRect().height,font:getComputedStyle(el).fontSize}))')
    assert len({round(box['y'], 1) for box in boxes[::2]}) == 1
    assert len({round(box['y'], 1) for box in boxes[1::2]}) == 1
    assert len({box['font'] for box in boxes}) == 1
    assert panel.locator('table').evaluate('el=>el.scrollWidth<=el.parentElement.clientWidth')
    page.screenshot(path=str(tmp_path / 'restores-statistics-desktop.png'), full_page=True)
    page.set_viewport_size({'width': 390, 'height': 844})
    assert panel.locator('.queue-table-wrap').evaluate('el=>el.scrollWidth>el.clientWidth && getComputedStyle(el).overflowX==="auto"')
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    assert not errors
    page.close()


@pytest.mark.parametrize('width', [1440, 1050, 780, 390])
def test_wave_is_left_aligned_and_state_stays_centered_before_the_divider(browser, tmp_path, width):
    page = render(browser, width=width)
    page.evaluate('waves=>renderTransferQueue({waves,restore_monitor:true})', [
        wave(),
        wave(wave_id=110, operational_state='RESTORE + TRANSFER',
             restore={}, operational_state_elapsed_seconds=90061),
        wave(wave_id=111, status='PAUSED', operational_state='PAUSED', restore={}),
        wave(wave_id=112, status='FAILED', operational_state='RESTORE REAPPROVAL REQUIRED', restore={}),
    ])
    table = page.locator('.restore-operation table')
    assert table.locator('tbody tr').count() == 4
    geometry = table.evaluate('''table=>{
      const center=node=>{const box=node.getBoundingClientRect();return box.x+box.width/2};
      const left=node=>node.getBoundingClientRect().left;
      const waveHeader=table.tHead.rows[0].cells[0],stateHeader=table.tHead.rows[0].cells[1];
      const headerText=document.createRange();headerText.selectNodeContents(waveHeader.firstChild);
      return {
        waveHeaderAlign:getComputedStyle(waveHeader).textAlign,
        stateHeaderAlign:getComputedStyle(stateHeader).textAlign,
        headerTextLeft:headerText.getBoundingClientRect().left,
        stateHeaderCenter:center(stateHeader),
        divider:[stateHeader,...[...table.tBodies[0].rows].map(row=>row.cells[1])].map(cell=>({
          width:getComputedStyle(cell).borderRightWidth,style:getComputedStyle(cell).borderRightStyle,
          color:getComputedStyle(cell).borderRightColor,x:cell.getBoundingClientRect().right})),
        rows:[...table.tBodies[0].rows].map(row=>({
          waveAlign:getComputedStyle(row.cells[0]).textAlign,
          linkAlign:getComputedStyle(row.querySelector('.queue-wave-link')).textAlign,
          linkLeft:left(row.querySelector('.queue-wave-link')),
          stateCenter:center(row.cells[1]),badgeCenter:center(row.querySelector('.queue-state')),
          clockCenter:center(row.querySelector('.queue-state-elapsed')),
        }))
      };
    }''')
    assert geometry['waveHeaderAlign'] == 'left'
    assert geometry['stateHeaderAlign'] == 'center'
    for row in geometry['rows']:
        assert row['waveAlign'] == row['linkAlign'] == 'left'
        assert abs(row['linkLeft'] - geometry['headerTextLeft']) < 1
        assert abs(row['stateCenter'] - geometry['stateHeaderCenter']) < 1
        assert abs(row['badgeCenter'] - row['stateCenter']) < 1
        assert abs(row['clockCenter'] - row['stateCenter']) < 1
    assert all(line['width'] == '1px' and line['style'] == 'solid'
               and line['color'] == 'rgb(51, 65, 85)' for line in geometry['divider'])
    assert max(line['x'] for line in geometry['divider']) - min(line['x'] for line in geometry['divider']) < 1
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.screenshot(path=str(tmp_path / f'restore-column-alignment-{width}.png'), full_page=True)
    page.close()


@pytest.mark.parametrize('width', [1440, 1050, 780, 390])
def test_decorative_icons_have_their_own_column_and_align_with_every_metric_row(browser, tmp_path, width):
    page = render(browser, width=width)
    page.evaluate('waves=>renderTransferQueue({waves,restore_monitor:true})', [
        wave(wave_id=67, total_files=500000, total_bytes=594 * 1024**2),
        wave(wave_id=109, total_files=2494, total_bytes=5 * 1024**4),
        wave(wave_id=110, total_files=4, total_bytes=1000),
        wave(wave_id=111, total_files=0, total_bytes=0),
        wave(wave_id=112, total_files=7654322, total_bytes=1.27 * 1024**5),
    ])
    table = page.locator('.restore-operation table')
    header = table.locator('thead .queue-metric-icon-column')
    assert header.inner_text() == ''
    assert header.get_attribute('aria-hidden') == 'true'
    assert header.locator('.help').count() == 0
    assert table.locator('tbody tr').count() == 5
    rows = table.locator('tbody tr').evaluate_all('''rows=>{
      const center=node=>{const r=node.getBoundingClientRect();return {x:r.x+r.width/2,y:r.y+r.height/2}};
      return rows.map(row=>({
        cells:row.cells.length,
        iconColumns:row.querySelectorAll('td.queue-metric-icon-column').length,
        columnWidth:row.cells[2].getBoundingClientRect().width,
        hidden:row.cells[2].getAttribute('aria-hidden'),
        icons:[...row.querySelectorAll('svg')].map(center),
        otherIcons:row.querySelectorAll('td:not(.queue-metric-icon-column) svg').length,
        metrics:[...row.cells].slice(3).map(cell=>[...cell.querySelectorAll('.queue-metric-line')].map(center)),
        labels:[...row.cells].slice(3).map(cell=>[...cell.querySelectorAll('.queue-metric-line')].map(line=>line.getAttribute('aria-label'))),
      }));
    }''')
    for row in rows:
        assert row['cells'] == 8 and row['iconColumns'] == 1
        assert row['hidden'] == 'true' and row['columnWidth'] < 40
        assert len(row['icons']) == 2 and row['otherIcons'] == 0
        assert len(row['metrics']) == 5
        for lines, labels in zip(row['metrics'], row['labels']):
            assert len(lines) == 2
            assert labels[0].startswith('Arquivos: ') and labels[1].startswith('Tamanho: ')
            for icon, line in zip(row['icons'], lines):
                assert abs(icon['y'] - line['y']) < 1
    centers = [icon['x'] for row in rows for icon in row['icons']]
    assert max(centers) - min(centers) < 1
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.screenshot(path=str(tmp_path / f'restore-icon-column-{width}.png'), full_page=True)
    page.close()


@pytest.mark.parametrize('case', ['empty', 'planned', 'mixed', 'zero-byte', 'complete', 'missing-failures', 'long-state'])
def test_empty_planned_zero_and_large_values_remain_readable(browser, case):
    page = render(browser)
    data = wave()
    waves = [data]
    planned = wave(wave_id=110, status='RESTORE_SCHEDULED', operational_state='RESTORE SCHEDULED',
        planned_restore_at='2030-01-01T00:00:00Z', total_files=0, total_bytes=0, restore={})
    if case == 'empty':
        waves = []
    elif case == 'planned':
        waves = [planned]
    elif case == 'mixed':
        waves = [planned, data]
    elif case == 'zero-byte':
        data.update(total_bytes=0, restored_bytes=0, transferred_bytes=0)
    elif case == 'complete':
        data.update(total_files=2494, total_bytes=5*1024**4, restored_files=2494,
            restored_bytes=5*1024**4, transferred_files=2494, transferred_bytes=5*1024**4)
    elif case == 'missing-failures':
        del data['failed_files'], data['failed_bytes']
    elif case == 'long-state':
        data.update(operational_state='RESTORE REAPPROVAL REQUIRED', total_files=7654322, total_bytes=1.27*1024**5)
    page.evaluate('waves=>renderTransferQueue({waves})', waves)
    panel = page.locator('.restore-operation')
    assert panel.locator('table').count() == 1
    assert 'NaN' not in panel.inner_text() and 'Infinity' not in panel.inner_text()
    if case == 'empty':
        assert panel.locator('td[colspan="8"]').inner_text() == 'Nenhuma wave aguardando restore.'
    elif case == 'mixed':
        assert panel.locator('.queue-wave-link').all_text_contents() == ['#109', '#110']
    elif case == 'complete':
        assert '5,00 TB' in panel.inner_text()
        assert panel.locator('tbody td').last.inner_text() == '100%\n100%'
    elif case == 'zero-byte':
        assert panel.locator('tbody td').last.inner_text() == '25,0%\n0,0%'
    elif case == 'missing-failures':
        assert panel.locator('tbody td').nth(6).inner_text() == '—\n—'
    elif case == 'long-state':
        assert '1,27 PB' in panel.inner_text()
    page.close()
