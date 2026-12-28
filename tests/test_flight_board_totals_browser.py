"""Actual flight board rendering: newest first and shared outline metric icons."""
import json
import os
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness
from test_restore_statistics_browser import browser, render as restore_page, wave
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def board_page(browser):
    shell=Path('app/static/index.html').read_text()
    page=browser.new_page(viewport={'width':1513,'height':1000})
    page.route('**/*',lambda route:route.abort())
    modal=next(line for line in shell.splitlines() if line.startswith('  <div id="flight-board-modal"'))
    page.set_content(f'<style>{production_styles(shell)}</style>{modal}')
    page.evaluate('''()=>{
      window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
      window.fmt=n=>Number(n).toLocaleString('pt-BR');window.bytes=String;window.duration=String;
      window.escape=v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      window.openModal=id=>$(id).classList.remove('hidden');
    }''')
    for name in ('flightBoardDate','flightBoardPhase','flightBoardDuration','flightBoardMoment','flightBoardPhaseTooltip',
                 'flightBoardBar','flightBoardBars','flightBoardWaveProgressLabel','flightBoardAxis','waveMetricIcon','waveMetricBytes'):
        line=next(line for line in shell.splitlines() if line.lstrip().startswith('function '+name+'('))
        page.add_script_tag(content=line)
    start=shell.index('  function flightBoardTransferSchedule(')
    page.add_script_tag(content=shell[start:shell.index('  function openFlightBoardLoading(',start)])
    marker=shell.index('    const priorModal=renderFlightBoardModal;')
    start=shell.rfind('<script>',0,marker)+len('<script>')
    page.add_script_tag(content=shell[start:shell.index('</script>',marker)])
    return page


def test_timeline_progress_and_lane_origins_use_the_selected_locale(browser):
    p = board_page(browser)
    install_freshness(p)
    p.evaluate("""()=>{
      window.uiText=text=>t(text);
      window.fmt=n=>Number(n).toLocaleString(raijinLocale());
      const start_at='2026-12-01',end_at='2026-12-04',wave_name='Restaurando <b>raw</b>';
      const data={timeline_start_at:start_at,timeline_end_at:end_at,
        transfer_lane:{phases:['1234 segmento(s) observados na lane; #1: '+wave_name,
          'projeção da fila pronta aguardando Raiju','prazo de referência já ultrapassado; backlog ainda pendente']
          .map(entry_reason=>({kind:'TRANSFER',start_at,end_at,entry_reason}))},
        waves:['Concluído','Transferindo','Restaurando','Entrega preservada'].map((phase,i)=>({
          wave_id:i+1,wave_name,restore_requested_at:start_at,transfer_started_at:start_at,
          work_progress:{phase,percent:50,label:'50% '+phase},phases:[{kind:'RESTORE',start_at,end_at}]
        }))};
      window.draw=locale=>{raijinLocale=()=>locale;renderFlightBoardModal(data,'Timeline','')};
      draw('en-US');
    }""")
    labels = p.locator('.flight-board-progress-label')
    lane = p.locator('.flight-board-transfer-lane .flight-board-phase')
    assert labels.all_text_contents() == ['50% Restoring', '50% Transferring', '50% Completed']
    assert '50% Preserved delivery' in p.locator('.flight-board-table').inner_text()
    assert 'Observed lane segments: 1,234; #1: Restaurando <b>raw</b>' in lane.first.get_attribute('data-popup-text')
    assert 'ready queue' in lane.nth(1).get_attribute('data-popup-text')
    assert 'deadline exceeded' in lane.nth(2).get_attribute('data-popup-text')
    assert p.locator('.flight-board-label b').count() == 0
    p.evaluate("draw('pt-BR')")
    assert labels.all_text_contents() == ['50% Restaurando', '50% Transferindo', '50% Concluído']
    assert '50% Entrega preservada' in p.locator('.flight-board-table').inner_text()
    assert 'Duração efetiva:' in p.locator('.flight-board-table').inner_text()
    assert 'Segmentos observados na lane: 1.234' in lane.first.get_attribute('data-popup-text')
    p.close()


def test_timeline_localizes_restore_and_uses_raijin_popup(browser):
    p = board_page(browser)
    shell = Path('app/static/index.html').read_text()
    p.add_script_tag(content=next(line for line in shell.splitlines() if "tooltip.id='raijin-context-tooltip'" in line))
    catalog = json.loads(Path('app/static/locales/en-US.json').read_text())
    p.evaluate("""catalog => {
      window.uiText=text=>catalog[text]||text;
      raijinLocale=()=> 'en-US';
      renderFlightBoardModal({timeline_start_at:'2026-12-01',timeline_end_at:'2026-12-04',
        waves:[{wave_id:42,wave_name:'Example',status:'RESTORING',restore_waiting_for_capacity:true,
          restore_hold_reason:'RESTORE_SLOT_CAPACITY',restore_slots_capacity:3,restore_slots_occupied:3,
          phases:[{kind:'RESTORE',start_at:'2026-12-01',end_at:'2026-12-02',planned:true,
            wave_tooltip:{wave_id:42,wave_name:'Example',status:'RESTORING',
              highlight:'previsão de restore; ainda não submetida à AWS.',
              restore:{planned:true,tier:'BULK',total_objects:17},transfer:{}}}]}]},'Flight board','');
    }""", catalog)
    assert p.get_by_text('Waiting for a restore slot.').is_visible()
    bar = p.locator('.flight-board-phase')
    assert bar.get_attribute('title') is None
    bar.hover()
    popup = p.locator('#raijin-context-tooltip')
    assert popup.is_visible()
    assert 'Transfer (0%)' in popup.inner_text()
    assert 'Available: 0 / 17 objects' in popup.inner_text()
    assert 'not yet submitted to AWS' in popup.inner_text()
    p.keyboard.press('Escape')
    assert popup.is_hidden()
    bar.focus()
    assert popup.is_visible()
    p.close()


@pytest.mark.parametrize('overlay', [False, True, 'refresh'])
def test_published_resync_keeps_focus_scroll_and_original_modal_owner(browser, overlay):
    p = board_page(browser)
    shell = Path('app/static/index.html').read_text()
    p.clock.install()
    p.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('const modalStack=[];')))
    p.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function closeFlightBoardModal(')))
    start = shell.index('  function openFlightBoardLoading(')
    p.add_script_tag(content=shell[start:shell.index('  async function showFlightBoard(', start)])
    install_freshness(p)
    for name in ('console-panel-reads.js', 'console-flight-board.js'):
        p.add_script_tag(content=Path('app/static/'+name).read_text())
    p.evaluate("""async()=>{
      document.body.insertAdjacentHTML('afterbegin','<button id="launch">Timeline</button>');
      $('#launch').focus();
      window.selectedSource=24;
      window.calls=[];
      window.api=async path=>{
        calls.push(path);
        if(calls.length===2)await new Promise(resolve=>window.release=resolve);
        const data={timeline_start_at:'2026-12-01',timeline_end_at:'2026-12-08',
          waves:Array.from({length:60},(_,i)=>({wave_id:i+1,wave_name:'wave '+calls.length,
            status:'RESTORING',phases:[]}))};
        RaijinFlightPublication.record(data,new Headers({'X-Raijin-Read-Version':String(calls.length),
          'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Computed-At':'2026-12-01T00:00:00Z'}));
        return data;
      };
      await loadFlightBoard({path:'/api/flight-board',title:()=> 'Timeline',
        loadingTitle:'Loading',introduction:'Test',emptyMessage:'Empty'});
      const content=$('#flight-board-content');
      content.focus();content.scrollTop=120;
      document.dispatchEvent(new Event('raijin:flight-board-resync'));
    }""")
    if overlay == 'refresh':
        p.focus('#flight-board-refresh')
    elif overlay:
        p.evaluate("""()=>{
          document.body.insertAdjacentHTML('beforeend','<div id="overlay" class="modal hidden"><button id="above">OK</button></div>');
          openModal('#overlay');
        }""")
    p.clock.fast_forward(600)
    p.wait_for_function('calls.length===2')
    p.evaluate("""()=>{
      window.uiText=text=>t(text);
      raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert p.locator('#flight-board-refresh').inner_text() == 'Refreshing…'
    assert 'Transfer' in p.locator('.flight-board-legend').inner_text()
    assert 'Transferência' not in p.locator('.flight-board-legend').inner_text()
    assert 'timeline may have changed' in p.locator('[data-flight-board-stale]').inner_text()
    assert p.evaluate("$('#flight-board-content').scrollTop") == 120
    if overlay == 'refresh':
        assert p.evaluate('document.activeElement.id') == 'flight-board-refresh'
        assert p.locator('#flight-board-refresh').is_disabled()
        p.keyboard.press('Enter')
        assert p.evaluate('calls.length') == 2
    p.evaluate('release()')
    p.wait_for_function("$('#flight-board-content').textContent.includes('wave 2')")
    assert p.evaluate('calls') == ['/api/flight-board','/api/flight-board?published_only=true']
    if overlay is True:
        assert p.evaluate('modalStack.at(-1)') == '#overlay'
        assert p.evaluate('document.activeElement.id') == 'above'
        p.evaluate("closeModal('#overlay')")
    expected = 'flight-board-refresh' if overlay == 'refresh' else 'flight-board-content'
    assert p.evaluate("document.activeElement.id") == expected
    assert p.evaluate("$('#flight-board-content').scrollTop") == 120
    assert p.evaluate("$('#flight-board-modal')._returnFocus.id") == 'launch'
    p.evaluate("()=>{raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))}")
    assert 'Transferência' in p.locator('.flight-board-legend').inner_text()
    assert p.evaluate('calls.length') == 2
    p.evaluate('closeFlightBoardModal()')
    assert p.evaluate("document.activeElement.id") == 'launch'
    p.close()


def availability_page(browser):
    shell=Path('app/static/index.html').read_text()
    page=browser.new_page()
    page.set_content('<button id="flight-board-button"></button>')
    page.add_script_tag(path='app/static/console-panel-reads.js')
    install_freshness(page)
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(content="window.$=s=>document.querySelector(s);window.requests=[];window.api=(url,options)=>new Promise((resolve,reject)=>requests.push({url,options,resolve,reject}));")
    start=shell.index('let flightBoardAvailabilitySequence=')
    page.add_script_tag(content=shell[start:shell.index('function flightBoardDate(',start)])
    return page


def test_hidden_availability_waits_for_its_view_without_using_heavy_slots(browser):
    page=availability_page(browser)
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<main id="view-queue"></main><main id="view-migrations" class="active"></main>');
      for(const id of [1,2,3]) RaijinPanelReads.fetchLong('/slow/'+id,{signal:new AbortController().signal});
      loadFlightBoardAvailability();
    }""")
    page.wait_for_function('requests.length>=2')
    assert page.evaluate('requests.map(r=>r.url)')==['/slow/1','/slow/2']
    page.evaluate("document.querySelector('#view-queue').classList.add('active')")
    page.wait_for_function('requests.length===3')
    assert page.evaluate('requests[2].url')=='/api/flight-board/availability?existence_only=true'
    assert page.evaluate('requests[2].options.globalRead')
    page.evaluate('requests[2].resolve({available:true})')
    page.wait_for_function("!$('#flight-board-button').disabled")
    assert page.evaluate('requests.length')==3
    page.close()


def test_hidden_source_probe_only_runs_for_latest_source_and_starts_clock_on_request(browser):
    shell=Path('app/static/index.html').read_text()
    page=availability_page(browser)
    page.clock.install()
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<main id="view-migrations"><button id="source-validate-destination"></button></main>');
      window.selectedSource=1;
    }""")
    marker="const validate=document.querySelector('#source-validate-destination')"
    start=shell.rfind('<script>',0,shell.index(marker))+len('<script>')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("""()=>{
      selectedSource=2;
      for(let i=0;i<3;i++)document.dispatchEvent(new Event('raijin:source-changed'));
    }""")
    page.clock.fast_forward(310000)
    assert page.evaluate('requests.length')==0
    assert not page.locator('[data-panel-read-progress]').count()
    page.evaluate("$('#view-migrations').classList.add('active')")
    page.wait_for_function('requests.length===1')
    assert page.evaluate('requests[0].url')=='/api/flight-board/availability?source_id=2&existence_only=true'
    page.clock.fast_forward(121000)
    assert page.locator('[data-panel-read-progress]').count()==1
    page.evaluate('requests[0].resolve({available:true,source_id:2})')
    page.wait_for_function("!$('#source-waves-timeline').disabled")
    assert not page.locator('[data-panel-read-progress]').count()
    assert page.evaluate('requests.length')==1
    page.close()


def test_queue_availability_remains_global_across_source_changes(browser):
    page=availability_page(browser)
    page.evaluate('()=>{window.selectedSource=1;loadFlightBoardAvailability();selectedSource=2;loadFlightBoardAvailability()}')
    assert page.evaluate('requests.length')==1
    page.evaluate('requests[0].resolve({available:false})')
    page.wait_for_function('requests.length===2')
    assert page.evaluate('requests.map(r=>r.url)')==['/api/flight-board/availability?existence_only=true']*2
    assert page.locator('#flight-board-button').is_disabled()
    page.evaluate('requests[1].resolve({available:true})')
    page.wait_for_function("!document.querySelector('#flight-board-button').disabled")
    assert 'global' in page.locator('#flight-board-button').get_attribute('data-tooltip-description')
    page.close()


def test_availability_coalesces_global_reads_and_recovers_only_after_success(browser):
    page=availability_page(browser)
    page.evaluate('()=>{loadFlightBoardAvailability();loadFlightBoardAvailability()}')
    assert page.evaluate('requests.length')==1
    page.evaluate('requests[0].resolve({available:true})')
    page.wait_for_function('requests.length===2')
    assert not page.locator('#flight-board-button').is_disabled()
    page.evaluate('loadFlightBoardAvailability();requests[1].reject(new Error("failed"))')
    page.wait_for_function("document.querySelector('#flight-board-button').dataset.tooltipDescription.includes('Não foi possível')")
    page.wait_for_timeout(20)
    assert page.evaluate('requests.length')==2
    assert not page.locator('#flight-board-button').is_disabled()
    page.close()


def test_source_timeline_ignores_old_source_and_avoids_full_count(browser):
    shell=Path('app/static/index.html').read_text()
    page=availability_page(browser)
    page.evaluate('''()=>{document.body.insertAdjacentHTML('beforeend','<button id="source-validate-destination"></button>');window.selectedSource=null}''')
    marker="const validate=document.querySelector('#source-validate-destination')"
    start=shell.rfind('<script>',0,shell.index(marker))+len('<script>')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('()=>{selectedSource=1;document.dispatchEvent(new Event("raijin:source-changed"));selectedSource=2;document.dispatchEvent(new Event("raijin:source-changed"))}')
    button=page.locator('#source-waves-timeline')
    assert button.is_disabled() and page.evaluate('requests.length')==2
    assert page.evaluate('requests.map(r=>r.options.signal.aborted)')==[True,False]
    assert all('existence_only=true' in url for url in page.evaluate('requests.map(r=>r.url)'))
    page.evaluate('requests[1].resolve({available:true})')
    page.wait_for_function("!document.querySelector('#source-waves-timeline').disabled")
    page.evaluate('requests[0].resolve({available:false})')
    page.wait_for_timeout(20)
    assert not button.is_disabled()
    page.evaluate('()=>{selectedSource=null;document.dispatchEvent(new Event("raijin:source-changed"))}')
    assert button.is_disabled() and 'hidden' in button.get_attribute('class')
    page.close()


def test_availability_rejects_wrong_scope_and_invalid_state_without_losing_last_result(browser):
    page=availability_page(browser)
    button=page.locator('#flight-board-button')
    page.evaluate('()=>{loadFlightBoardAvailability();requests[0].resolve({available:true,source_id:null})}')
    page.wait_for_function("!$('#flight-board-button').disabled")
    for index,data in enumerate([dict(available=False,source_id=3),{},dict(available='false')],1):
        page.evaluate('data=>{loadFlightBoardAvailability();requests.at(-1).resolve(data)}',data)
        page.wait_for_function('flightBoardAvailabilityPending===null')
        assert 'Não foi possível' in button.get_attribute('data-tooltip-description')
        assert not button.is_disabled()
        assert page.evaluate('requests.length')==index+1
    page.close()


def test_availability_does_not_start_followup_while_tab_is_hidden(browser):
    page=availability_page(browser)
    page.evaluate('()=>{loadFlightBoardAvailability();loadFlightBoardAvailability();Object.defineProperty(document,"hidden",{value:true,configurable:true})}')
    page.evaluate('requests[0].resolve({available:true})')
    page.wait_for_function("!document.querySelector('#flight-board-button').disabled")
    page.wait_for_timeout(20)
    assert page.evaluate('requests.length')==1
    page.close()


def test_timeline_hints_follow_language_without_new_probes(browser):
    shell=Path('app/static/index.html').read_text()
    page=availability_page(browser)
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<button id="source-validate-destination"></button>');
      window.selectedSource=15;void loadFlightBoardAvailability();
    }""")
    marker="const validate=document.querySelector('#source-validate-destination')"
    start=shell.rfind('<script>',0,shell.index(marker))+len('<script>')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.wait_for_function('requests.length===2')
    source=page.locator('#source-waves-timeline')
    queue=page.locator('#flight-board-button')
    assert 'Verificando' in source.get_attribute('data-tooltip-description')
    page.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Checking the global' in queue.get_attribute('data-tooltip-description')
    page.evaluate('requests[0].resolve({available:false});requests[1].resolve({available:true,source_id:15})')
    page.wait_for_function("!$('#source-waves-timeline').disabled")
    source.focus()
    popup=page.locator('#raijin-button-tooltip')
    assert 'pipeline waves for this source' in popup.inner_text()
    assert 'no dynamic waves' in queue.get_attribute('data-tooltip-description')
    page.evaluate("raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'waves de pipeline desta source' in popup.inner_text()
    assert 'Não há waves' in queue.get_attribute('data-tooltip-description')
    assert queue.is_disabled() and not source.is_disabled()
    # Empty title suppresses inherited browser hints in the shared tooltip component.
    assert source.get_attribute('title')==queue.get_attribute('title')==''
    assert page.evaluate('requests.length')==2
    page.close()


def test_queue_and_source_buttons_allow_one_read_and_one_followup_per_context(browser):
    shell=Path('app/static/index.html').read_text()
    page=availability_page(browser)
    page.evaluate('''()=>{document.body.insertAdjacentHTML('beforeend','<button id="source-validate-destination"></button>');
      window.selectedSource=1;loadFlightBoardAvailability()}''')
    marker="const validate=document.querySelector('#source-validate-destination')"
    start=shell.rfind('<script>',0,shell.index(marker))+len('<script>')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    urls=['/api/flight-board/availability?existence_only=true',
          '/api/flight-board/availability?source_id=1&existence_only=true']
    page.evaluate('''()=>{for(let i=0;i<5;i++){loadFlightBoardAvailability();document.dispatchEvent(new Event('raijin:source-changed'))}}''')
    assert page.evaluate('requests.map(r=>r.url)')==urls
    page.evaluate('requests[0].resolve({available:true})')
    page.evaluate('requests[1].resolve({available:false})')
    page.wait_for_function('requests.length===4')
    assert not page.locator('#flight-board-button').is_disabled()
    assert page.locator('#source-waves-timeline').is_disabled()
    page.evaluate('requests[3].resolve({available:true})')
    page.evaluate('requests[2].resolve({available:false})')
    page.wait_for_function("$('#flight-board-button').disabled && !$('#source-waves-timeline').disabled")
    assert page.evaluate('requests.map(r=>r.url)')==urls*2
    page.close()


def test_newest_wave_is_on_top_of_both_chart_and_table_with_identical_metric_icons(browser,tmp_path):
    p=board_page(browser);errors=[];p.on('pageerror',lambda error:errors.append(str(error)))
    p.evaluate('''()=>{
      const base={wave_name:'varstation-wave',status:'RESTORING',total_files:500000,total_bytes:5*1024**4,
        created_at:'2026-12-04T00:00:00Z',phases:[{kind:'RESTORE',start_at:'2026-12-04T00:00:00Z',end_at:'2026-12-05T00:00:00Z',elapsed_seconds:86400}]};
      window.data={timeline_start_at:'2026-12-01T00:00:00Z',timeline_end_at:'2026-12-08T00:00:00Z',
        waves:[{...base,wave_id:64},{...base,wave_id:111,created_at:'2026-12-06T00:00:00Z'},
          {...base,wave_id:109,created_at:'2026-12-05T00:00:00Z'},
          {...base,wave_id:110,created_at:'2026-12-05T00:00:00Z'},
          {...base,wave_id:999,created_at:'2026-12-02T00:00:00Z'}],transfer_lane:{phases:[]}};
      renderFlightBoardModal(data,'Histórico de bordo — execução #49','Introdução');
    }''')
    chart=p.locator('.flight-board-restore-row .flight-board-label').all_text_contents()
    table=p.locator('.flight-board-table tbody tr td:first-child').all_text_contents()
    assert chart==table==[f'#{n}: varstation-wave' for n in (111,110,109,64,999)]
    assert p.evaluate('data.waves.map(w=>w.wave_id)')==[64,111,109,110,999],'Never mutate the supplied timeline'
    assert p.locator('.flight-board-table th').all_text_contents()==['Wave','Status','Totais','Restore','Transferência']
    assert 'left:42.85714%' in p.locator('.flight-board-restore-row .flight-board-phase').first.get_attribute('style')
    pair=p.locator('.flight-board-totals').first
    assert pair.inner_text()=='500.000\n5,00 TB'
    assert pair.locator('svg').count()==2
    queue=restore_page(browser)
    queue.evaluate('w=>renderTransferQueue({waves:[w]})',wave())
    assert pair.locator('svg').evaluate_all('nodes=>nodes.map(n=>n.outerHTML)')==queue.locator('.restore-operation tbody .queue-metric-icon-column').first.locator('svg').evaluate_all('nodes=>nodes.map(n=>n.outerHTML)')
    for width in (1513,390):
        p.set_viewport_size({'width':width,'height':1000})
        assert pair.locator('svg').evaluate_all('nodes=>Math.abs(nodes[0].getBoundingClientRect().left-nodes[1].getBoundingClientRect().left)')<1
        wrap=p.locator('.flight-board-table-wrap')
        box=wrap.bounding_box();assert box['x']+box['width']<=width
        p.screenshot(path=str(tmp_path/f'flight-board-totals-{width}.png'))
    assert not errors,errors
    queue.close();p.close()


def test_zero_unknown_and_large_totals_and_legacy_id_order_are_not_confused(browser):
    p=board_page(browser)
    p.evaluate('''()=>{
      const w={wave_name:'empty',status:'PLANNED',phases:[]};
      renderFlightBoardModal({timeline_start_at:'2026-12-01',timeline_end_at:'2026-12-08',
        waves:[{...w,wave_id:1,total_files:0,total_bytes:0},{...w,wave_id:2},
          {...w,wave_id:3,total_files:7654322,total_bytes:2*1024**5}]},'Board','Introduction');
    }''')
    assert p.locator('.flight-board-totals').all_inner_texts()==['7.654.322\n2,00 PB','—\n—','0\n0,00 B']
    p.close()
