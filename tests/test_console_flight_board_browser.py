"""Flight board consumption: real Chromium, production read coordinator."""
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def install(page):
    page.evaluate('''() => {
      document.body.innerHTML=`<div id="flight-board-modal" class="modal hidden"><h2 id="flight-board-title"></h2>
        <button id="flight-board-refresh" onclick="refreshFlightBoard()">Atualizar</button>
        <div id="flight-board-content"></div></div>`;
      window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      window.uiText=text=>text;window.renders=[];window.errors=[];
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.closeModal=selector=>$(selector).classList.add('hidden');
      window.closeFlightBoardModal=()=>closeModal('#flight-board-modal');
      window.openFlightBoardLoading=title=>{
        $('#flight-board-title').textContent=title;
        $('#flight-board-content').innerHTML='<span class="flight-board-loading">Montando a timeline…</span>';
        openModal('#flight-board-modal');
      };
      window.renderFlightBoardModal=(data,title,introduction)=>{
        renders.push(data);$('#flight-board-title').textContent=title;
        $('#flight-board-content').innerHTML=`<p>${escape(introduction)}</p><details id="wave-detail"><summary>Wave</summary>
          <button data-wave-id="${data.waves[0].wave_id}">#${data.waves[0].wave_id}</button></details>`;
        openModal('#flight-board-modal');
      };
      window.setFlightBoardRefreshBusy=busy=>{
        $('#flight-board-refresh').disabled=busy;
        $('#flight-board-refresh').textContent=busy?'Atualizando…':'Atualizar';
      };
      window.renderFlightBoardLoadError=message=>{
        errors.push(message);$('#flight-board-content').textContent=message;
      };
      window.context=(key='source_id',id=64)=>({path:`/api/flight-board?${key}=${id}`,loadingTitle:`Bordo ${id}`,
        title:data=>`Bordo ${data.source_name}`,introduction:'Planejamento, restore e lane',emptyMessage:'Nenhuma wave.'});
      window.value={source_id:64,project_id:null,source_name:'source-64',waves:[{wave_id:109,pipeline_run_id:17}],
        generated_at:'2026-12-07T00:00:00Z',truncated:false};
      window.api=(path,options)=>{calls.push({path,signal:options.signal,method:options.method});return new Promise(resolve=>window.finish=()=>resolve(value))};
    }''')
    script(page, 'console-panel-reads.js')
    script(page, 'console-flight-board.js')


def test_closing_during_pending_read_never_reopens_the_modal(page):
    install(page)
    page.evaluate('window.pending=loadFlightBoard(context(),{initial:true});undefined')
    page.wait_for_function('calls.length===1')
    page.evaluate('closeFlightBoardModal()')
    page.evaluate('async()=>{finish();await pending}')
    assert page.locator('#flight-board-modal').get_attribute('class') == 'modal hidden'
    assert page.evaluate('renders.length') == 0


def test_global_board_survives_project_and_source_changes_and_accepts_global_changes(page):
    install(page)
    page.evaluate('''()=>{value.source_id=null;value.project_id=null;
      window.pending=loadFlightBoard({...context(),path:'/api/flight-board'},{initial:true})}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{selectedSource='99';raijinSelectedProjectId='3';
      document.dispatchEvent(new Event('raijin:project-changed'));
      document.dispatchEvent(new Event('raijin:source-changed'))}''')
    assert page.locator('#flight-board-modal').is_visible()
    assert not page.evaluate('calls[0].signal.aborted')
    page.evaluate('async()=>{finish();await pending}')
    assert page.locator('[data-wave-id="109"]').count() == 1
    page.evaluate('''()=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
      {detail:{source_id:100,migration_project_id:7,topics:['queue']}}))''')
    assert page.locator('[data-flight-board-stale]').count() == 1


def opened(page):
    install(page)
    page.evaluate('window.pending=loadFlightBoard(context(),{initial:true});undefined')
    page.wait_for_function('calls.length===1')
    page.evaluate('async()=>{finish();await pending}')


def test_change_notice_does_not_start_queries_or_lose_invalidation_during_refresh(page):
    opened(page)
    page.evaluate('''()=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
      {detail:{source_id:65,topics:['queue']}}))''')
    assert page.locator('[data-flight-board-stale]').count() == 0
    page.evaluate('''()=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
      {detail:{source_id:64,topics:['queue']}}))''')
    assert 'pode ter mudado' in page.locator('[data-flight-board-stale]').inner_text()
    assert page.evaluate('calls.length') == 1
    page.evaluate('window.update=refreshFlightBoard();undefined')
    page.wait_for_function('calls.length===2')
    page.evaluate('''()=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
      {detail:{source_id:64,topics:['waves']}}))''')
    page.evaluate('async()=>{finish();await update}')
    assert page.locator('[data-flight-board-stale]').count() == 1
    assert page.evaluate('calls.length') == 2
    page.evaluate('window.update=refreshFlightBoard();undefined')
    page.wait_for_function('calls.length===3')
    page.evaluate('async()=>{finish();await update}')
    assert page.locator('[data-flight-board-stale]').count() == 0


@pytest.mark.parametrize('kind, family', [('source_id','flight-source'),
                                         ('project_id','flight-project'), ('run_id','flight-run')])
def test_exact_publication_only_marks_matching_timeline(page, kind, family):
    install(page)
    page.evaluate("""async kind=>{
      value={...value,source_id:null,project_id:null,[kind]:17};
      api=async()=>{calls.push({});return value};
      await loadFlightBoard(context(kind,17),{initial:true});
      window.publish=(family,scope_id)=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
        {detail:{kind:'FLIGHT_BOARD_PUBLISHED',family,scope_id,version:'9'}}));
    }""",kind)
    page.evaluate("family=>{publish('flight-global','0');publish(family,'18')}",family)
    assert page.locator('[data-flight-board-stale]').count()==0
    page.evaluate("family=>{publish(family,'17');publish(family,'17')}",family)
    assert page.locator('[data-flight-board-stale]').count()==1
    assert page.evaluate('calls.length')==1


def published_board(page):
    install(page)
    page.clock.install()
    page.evaluate("""async()=>{
      window.publish=(version,scope_id='64')=>document.dispatchEvent(new CustomEvent('raijin:operation-change',
        {detail:{kind:'FLIGHT_BOARD_PUBLISHED',family:'flight-source',scope_id,version}}));
      window.api=async path=>{
        calls.push(path);
        const data={...value};
        RaijinFlightPublication.record(data,new Headers({'X-Raijin-Read-Version':String(calls.length),
          'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Computed-At':'2026-11-15T12:00:00Z'}));
        if(calls.length===2)await new Promise(resolve=>window.release=resolve);
        return data;
      };
      await loadFlightBoard(context());
    }""")


@pytest.mark.parametrize('persisted', [True, False])
def test_publication_during_first_read_waits_for_response_provenance(page, persisted):
    install(page)
    page.clock.install()
    page.evaluate("""()=>{window.first=loadFlightBoard(context())}""")
    page.wait_for_function('calls.length===1')
    page.evaluate("""async persisted=>{
      document.dispatchEvent(new CustomEvent('raijin:operation-change',{detail:{
        kind:'FLIGHT_BOARD_PUBLISHED',family:'flight-source',scope_id:'64',version:'2'}}));
      if(persisted) RaijinFlightPublication.record(value,new Headers({'X-Raijin-Read-Version':'1',
        'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Computed-At':'2026-11-15T12:00:00Z'}));
      finish();await first;
    }""", persisted)
    page.clock.fast_forward(600)
    assert page.evaluate('calls.length') == (2 if persisted else 1)
    if persisted:
        assert page.evaluate('calls.at(-1).path.endsWith("published_only=true")')
    page.evaluate('closeFlightBoardModal()')


@pytest.mark.parametrize('extra,expected', [
    ("", 2),
    ("document.dispatchEvent(new Event('raijin:flight-board-resync'))", 3),
    ("publish('3')", 3),
    ("publish('3');publish('2')", 3),
    ("document.dispatchEvent(new CustomEvent('raijin:operation-change',"
     "{detail:{topics:['queue']}}))", 3),
])
def test_inflight_publication_already_in_response_needs_no_duplicate_read(page, extra, expected):
    published_board(page)
    page.evaluate("publish('2')")
    page.clock.fast_forward(600)
    page.wait_for_function('calls.length===2')
    page.evaluate("publish('2');publish('2')")
    if extra:
        page.evaluate(extra)
    page.evaluate('async()=>{const p=refreshFlightBoard();release();await p}')
    page.clock.fast_forward(600)
    assert page.evaluate('calls.length') == expected
    assert not page.locator('[data-flight-board-stale]').count()


def test_same_version_hint_rechecks_stale_board_only_once(page):
    install(page)
    page.clock.install()
    page.evaluate("""async()=>{
      window.hint=()=>document.dispatchEvent(new CustomEvent('raijin:operation-change',{detail:{
        kind:'FLIGHT_BOARD_PUBLISHED',family:'flight-source',scope_id:'64',version:'42'}}));
      api=async path=>{
        calls.push(path);
        const data={...value};
        RaijinFlightPublication.record(data,new Headers({'X-Raijin-Read-Version':'42',
          'X-Raijin-Read-State':calls.length===1?'STALE':'AVAILABLE',
          'X-Raijin-Read-Computed-At':'2026-11-15T12:00:00Z'}));
        return data;
      };
      await loadFlightBoard(context());
      for(let i=0;i<50;i++)hint();
    }""")
    page.clock.fast_forward(600)
    path = '/api/flight-board?source_id=64'
    assert page.evaluate('calls') == [path, path+'&published_only=true']
    assert page.locator('[data-flight-board-stamp]').get_attribute('data-popup-text').startswith('Versão 42')
    page.evaluate('hint()')
    page.clock.fast_forward(600)
    assert page.evaluate('[calls.length,renders.length]') == [2, 1]


def test_published_board_coalesces_continuous_events_and_one_inflight_followup(page):
    published_board(page)
    page.evaluate("publish('1');publish('2','65')")
    page.clock.fast_forward(600)
    assert page.evaluate('calls.length') == 1
    page.evaluate("for(let i=0;i<50;i++)publish('2')")
    page.clock.fast_forward(600)
    page.wait_for_function('calls.length===2')
    assert page.locator('#flight-board-refresh').is_disabled()
    page.evaluate("for(let i=0;i<50;i++)publish('3')")
    page.clock.fast_forward(1000)
    assert page.evaluate('calls.length') == 2
    page.evaluate('async()=>{const p=refreshFlightBoard();release();await p}')
    page.clock.fast_forward(600)
    page.wait_for_function("document.querySelector('[data-flight-board-stamp]').dataset.popupText?.includes('Versão 3')")
    path = '/api/flight-board?source_id=64'
    assert page.evaluate('calls') == [path, path+'&published_only=true', path+'&published_only=true']
    assert page.evaluate('renders.length') == 1
    assert not page.locator('[data-flight-board-stale]').count()


@pytest.mark.parametrize('action', ['closeFlightBoardModal()', "selectedSource='65'",
                                    "document.dispatchEvent(new Event('raijin:project-changed'))"])
def test_publication_timer_cannot_escape_visit(page, action):
    published_board(page)
    page.evaluate("publish('2')")
    page.evaluate(action)
    page.clock.fast_forward(1000)
    assert page.evaluate('calls.length') == 1


def test_manual_failure_retries_only_published_and_keeps_version_through_activity(page):
    published_board(page)
    page.evaluate("""async()=>{
      api=async path=>{calls.push(path);throw Object.assign(Error('pending'),{status:503})};
      await refreshFlightBoard();
      for(let i=0;i<100;i++)document.dispatchEvent(new CustomEvent('raijin:operation-change',
        {detail:{source_id:64,topics:['queue']}}));
    }""")
    stamp = page.locator('[data-flight-board-stamp]')
    assert 'Resultado anterior · Versão 1' in stamp.inner_text()
    assert page.evaluate('calls.length') == 2
    page.clock.fast_forward(6100)
    page.wait_for_function('calls.length===3')
    assert page.evaluate('calls.at(-1).endsWith("published_only=true")')
    assert page.evaluate('renders.length') == 1
    assert page.locator('[data-wave-id="109"]').count() == 1


def test_unidentified_background_response_cannot_replace_board_or_lose_next_publication(page):
    published_board(page)
    page.evaluate("""()=>{
      api=async path=>{
        calls.push(path);
        const d={...value,waves:[{wave_id:110}]};
        if (calls.length>2) RaijinFlightPublication.record(d,new Headers({
          'X-Raijin-Read-Version':'3','X-Raijin-Read-State':'AVAILABLE',
          'X-Raijin-Read-Computed-At':'2026-11-15T12:03:00Z'}));
        return d;
      };
      publish('2');
    }""")
    page.clock.fast_forward(600)
    page.wait_for_function("document.querySelector('[data-panel-read-error]')")
    assert page.locator('[data-wave-id="109"]').count() == 1
    assert 'Resultado anterior · Versão 1' in page.locator('[data-flight-board-stamp]').inner_text()
    page.evaluate("publish('3')")
    page.clock.fast_forward(700)
    assert page.evaluate('calls.length') == 2
    page.clock.fast_forward(6100)
    page.wait_for_function("document.querySelector('[data-wave-id=\"110\"]')")
    assert page.evaluate('calls.length') == 3
    assert page.locator('[data-flight-board-stamp]').get_attribute('data-popup-text').startswith('Versão 3')


@pytest.mark.parametrize('status', [401, 403, 404])
def test_denied_or_removed_board_is_not_reused(page, status):
    published_board(page)
    page.evaluate("""async status=>{
      api=async()=>{throw Object.assign(Error('denied'),{status})};
      await refreshFlightBoard();
    }""", status)
    assert not page.locator('[data-wave-id],[data-flight-board-stamp]').count()
    assert page.locator('#flight-board-refresh').is_enabled()
    page.evaluate("""()=>{closeFlightBoardModal();api=()=>new Promise(()=>{});loadFlightBoard(context())}""")
    assert not page.locator('[data-wave-id],[data-flight-board-previous]').count()


def test_transient_failure_retries_only_the_published_route(page):
    published_board(page)
    page.evaluate("""()=>{
      api=async path=>{calls.push(path);if(calls.length===2)
        throw Object.assign(Error('pending'),{status:503});return value};
      publish('2');
    }""")
    page.clock.fast_forward(600)
    page.wait_for_function("document.querySelector('[data-panel-read-error]')")
    page.evaluate("publish('3')")
    page.clock.fast_forward(700)
    assert page.evaluate('calls.length') == 2
    page.clock.fast_forward(6100)
    page.wait_for_function('calls.length===3')
    assert page.evaluate('calls.slice(1)') == ['/api/flight-board?source_id=64&published_only=true'] * 2


@pytest.mark.parametrize('code', ['FLIGHT_CAPTURE_INCOMPLETE', 'FLIGHT_PRIVATE_PUBLICATION_STALE',
                                  'FLIGHT_READ_UNAVAILABLE'])
def test_initial_published_failure_never_retries_live_after_demotion(page, code):
    install(page)
    page.clock.install()
    page.evaluate("""async code=>{
      api=async path=>{
        calls.push(path);
        if(calls.length===1)throw Object.assign(Error('unavailable'),{status:503,code});
        if(path.includes('published_only'))throw Object.assign(Error('demoted'),{status:409});
        return value;
      };
      await loadFlightBoard(context());
    }""", code)
    page.clock.fast_forward(6100)
    assert page.evaluate('calls') == ['/api/flight-board?source_id=64',
                                      '/api/flight-board?source_id=64&published_only=true']
    assert page.evaluate('renders.length') == 0
    page.clock.fast_forward(30000)
    assert page.evaluate('calls.length') == 2
    assert page.evaluate('refreshFlightBoard()')
    assert page.evaluate('calls.at(-1)') == '/api/flight-board?source_id=64'


def test_previous_publication_waits_without_falling_back_to_live_read(page):
    published_board(page)
    page.evaluate("""()=>{
      api=async path=>{calls.push(path);throw Object.assign(Error('generic'),
        {status:503,code:'FLIGHT_PRIVATE_PUBLICATION_STALE'})};
      document.dispatchEvent(new Event('raijin:flight-board-resync'));
    }""")
    page.clock.fast_forward(600)
    warning = page.locator('[data-panel-read-error]').inner_text()
    assert 'dados anteriores preservados' in warning
    assert 'Aguardando uma nova publicação da timeline.' in warning
    assert 'Versão 1' in page.locator('[data-flight-board-stamp]').inner_text()
    assert page.evaluate('calls.slice(1)') == ['/api/flight-board?source_id=64&published_only=true']


def test_published_reconnect_demoted_route_preserves_result_until_manual_read(page):
    published_board(page)
    page.evaluate("""()=>{
      api=async path=>{calls.push(path);if(path.includes('published_only'))
          throw Object.assign(Error('demoted'),{status:409});return {...value}};
      document.dispatchEvent(new Event('raijin:flight-board-resync'));
    }""")
    page.clock.fast_forward(600)
    page.wait_for_function("document.querySelector('[data-panel-read-error]')")
    page.clock.fast_forward(10000)
    assert page.evaluate('calls.length') == 2
    assert 'Versão 1' in page.locator('[data-flight-board-stamp]').inner_text()
    assert page.evaluate('refreshFlightBoard()')
    assert page.evaluate('calls.at(-1)') == '/api/flight-board?source_id=64'


@pytest.mark.parametrize('persisted', [False, True])
def test_listener_resync_without_http_reconnect_uses_only_published_board(page, persisted):
    if persisted:
        published_board(page)
    else:
        opened(page)
        page.clock.install()
    page.evaluate("""()=>{
      for(let i=0;i<20;i++)document.dispatchEvent(new CustomEvent('raijin:operation-change',
        {detail:{kind:'RESYNC',topics:['waves']}}));
    }""")
    page.clock.fast_forward(650)
    assert page.locator('[data-flight-board-stale]').count()==1
    assert page.evaluate('calls.length') == (2 if persisted else 1)
    if persisted:
        assert page.evaluate('calls.at(-1)') == '/api/flight-board?source_id=64&published_only=true'
        page.evaluate('release()')
        page.wait_for_function("!document.querySelector('[data-flight-board-stale]')")
    page.evaluate('closeFlightBoardModal()')


def test_resync_marks_board_as_possibly_stale_without_background_read(page):
    opened(page)
    page.evaluate("document.dispatchEvent(new Event('raijin:flight-board-resync'))")
    assert page.locator('[data-flight-board-stale]').count() == 1
    assert page.evaluate('calls.length') == 1
    page.evaluate('closeFlightBoardModal()')
    assert page.locator('[data-flight-board-stale]').count() == 0


def test_reopening_same_context_shows_last_result_during_one_refresh(page):
    opened(page)
    page.evaluate('''()=>{closeFlightBoardModal();window.pending=loadFlightBoard(context(),{initial:true})}''')
    page.wait_for_function('calls.length===2')
    assert page.locator('[data-flight-board-previous]').count() == 1
    assert 'Resultado anterior' in page.locator('[data-flight-board-previous]').inner_text()
    assert page.locator('[data-wave-id="109"]').count() == 1
    assert page.evaluate('renders.length') == 2
    page.evaluate('async()=>{finish();await pending}')
    assert page.locator('[data-flight-board-previous]').count() == 0
    assert page.evaluate('calls.length') == 2


def test_reopening_another_context_never_displays_prior_board(page):
    opened(page)
    page.evaluate('''()=>{closeFlightBoardModal();window.pending=loadFlightBoard(context('source_id',65),{initial:true})}''')
    page.wait_for_function('calls.length===2')
    assert page.locator('[data-flight-board-previous]').count() == 0
    assert page.locator('[data-wave-id="109"]').count() == 0
    page.evaluate('closeFlightBoardModal()')


def test_reopened_previous_board_stays_visible_if_refresh_fails(page):
    opened(page)
    page.evaluate('''()=>{closeFlightBoardModal();api=async()=>{calls.push({});throw Error('banco indisponível')};
      window.pending=loadFlightBoard(context(),{initial:true})}''')
    page.evaluate('async()=>await pending')
    assert page.locator('[data-wave-id="109"]').count() == 1
    assert 'atualização indisponível' in page.locator('[data-flight-board-previous]').inner_text()
    assert page.evaluate('calls.length') == 2


def test_language_change_retains_scoped_publication_and_reading_position(page):
    opened(page)
    page.evaluate("""()=>{
      document.dispatchEvent(new CustomEvent('raijin:operation-change',{detail:{topics:['waves']}}));
      document.querySelector('details').open=true;
      document.querySelector('summary').focus();
      const content=document.querySelector('#flight-board-content');
      content.style='max-height:24px;overflow:auto';
      content.scrollTop=16;
      raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert page.locator('details[open] summary:focus').count() == 1
    assert page.eval_on_selector('#flight-board-content', 'node=>node.scrollTop') == 16
    assert 'timeline may have changed' in page.locator('[data-flight-board-stale]').inner_text()
    assert 'Previous result' in page.locator('[data-flight-board-stamp]').inner_text()
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('denied', [False, True])
def test_language_change_does_not_resurrect_denied_data_or_repeat_errors(page, denied):
    opened(page)
    page.evaluate("""async denied=>{
      api=async()=>{calls.push({});throw Object.assign(new Error('error'),denied
        ? {status:403} : {status:503,code:'FLIGHT_CAPTURE_INCOMPLETE'})};
      await refreshFlightBoard();
      raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""", denied)
    assert page.locator('#flight-board-modal').is_visible()
    if denied:
        assert page.locator('[data-wave-id]').count() == 0
        assert page.locator('#flight-board-title').inner_text() == 'Timeline unavailable'
    else:
        assert page.locator('[data-wave-id="109"]').count() == 1
        message = page.locator('[data-panel-read-error]').inner_text()
        assert 'previous data retained' in message and 'Full timeline coverage' in message
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('mode', ['generic-close', 'source', 'project'])
def test_all_close_and_navigation_paths_revoke_the_visit(page, mode):
    install(page)
    page.evaluate('window.pending=loadFlightBoard(context(),{initial:true});undefined')
    page.wait_for_function('calls.length===1')
    command = {
        'generic-close': "closeModal('#flight-board-modal')",
        'source': "selectedSource='65';document.dispatchEvent(new Event('raijin:source-changed'))",
        'project': "raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'))",
    }[mode]
    page.evaluate(command)
    page.evaluate('async()=>{await pending;finish();await Promise.resolve()}')
    assert page.evaluate('calls[0].signal.aborted')
    assert page.locator('#flight-board-modal').get_attribute('class') == 'modal hidden'
    assert page.evaluate('renders.length') == 0
    assert page.evaluate('errors.length') == 0  # Cancellation is never a fake timeout.


def test_close_before_first_frame_never_sends_the_request(page):
    install(page)
    page.evaluate('''async()=>{const read=loadFlightBoard(context(),{initial:true});
      closeFlightBoardModal();await read}''')
    assert page.evaluate('calls.length') == 0
    assert page.evaluate('renders.length') == 0


def test_concurrent_same_context_shares_one_request_and_one_renderer(page):
    install(page)
    page.evaluate('''()=>{window.reads=Array.from({length:30},()=>loadFlightBoard(context(),{initial:true}));
      window.all=Promise.all(reads)}''')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('reads.every(read=>read===reads[0])')
    page.evaluate('async()=>{finish();await all}')
    assert page.evaluate('renders.length') == 1
    assert page.locator('#flight-board-refresh').is_enabled()
    assert page.locator('#flight-board-content').get_attribute('aria-busy') == 'false'


def test_same_visit_clock_only_refresh_preserves_focus_details_and_dom(page):
    opened(page)
    page.locator('#wave-detail').evaluate('node=>node.open=true')
    page.locator('[data-wave-id]').evaluate("node=>node.dataset.sentinel='keep'")
    page.locator('[data-wave-id]').focus()
    page.evaluate("() => {value={...value,generated_at:'2026-12-07T00:01:00Z'};window.read=refreshFlightBoard()}")
    page.wait_for_function('calls.length===2')
    page.evaluate('async()=>{finish();await read}')
    assert page.evaluate('calls.length') == 2
    assert page.evaluate('renders.length') == 1
    assert page.locator('[data-sentinel="keep"]:focus').count() == 1
    assert page.locator('#wave-detail').evaluate('node=>node.open')
    # Phase/forecast clocks are data, not the disposable response timestamp.
    page.evaluate("() => {value={...value,timeline_end_at:'2026-12-07T02:00:00Z'};window.read=refreshFlightBoard()}")
    page.wait_for_function('calls.length===3')
    page.evaluate('async()=>{finish();await read}')
    assert page.evaluate('renders.length') == 2


def test_switch_scope_and_return_ignores_old_response_and_old_finally(page):
    install(page)
    page.evaluate('''()=>{window.finishes=[];api=(path,options)=>{calls.push({path,signal:options.signal});
      return new Promise(resolve=>finishes.push(resolve))};
      window.oldRead=loadFlightBoard(context(),{initial:true})}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{closeFlightBoardModal();window.newRead=loadFlightBoard(context(),{initial:true})}''')
    page.wait_for_function('calls.length===2')
    page.evaluate('''async()=>{await oldRead;finishes[0]({...value,waves:[{wave_id:999,pipeline_run_id:17}]});
      await Promise.resolve()}''')
    assert page.locator('#flight-board-refresh').is_disabled()
    assert page.evaluate('renders.length') == 0
    page.evaluate('''async()=>{finishes[1](value);await newRead}''')
    assert page.locator('[data-wave-id="109"]').count() == 1
    assert page.locator('[data-wave-id="999"]').count() == 0
    assert page.locator('#flight-board-refresh').is_enabled()


@pytest.mark.parametrize('kind,id', [('source_id', 64), ('run_id', 17), ('project_id', 2)])
def test_one_response_supplies_whole_board_in_each_scope(page, kind, id):
    install(page)
    page.evaluate('''([kind,id])=>{if(kind==='project_id')value={...value,source_id:null,project_id:id};
      value.transfer_lane={phases:[{kind:'TRANSFER',planned:true,start_at:'2026-12-07T01:00:00Z'}]};
      value.waves[0].phases=[{kind:'RESTORE',wave_tooltip:{text:'Evidence'}}];
      window.pending=loadFlightBoard(context(kind,id),{initial:true})}''', [kind, id])
    page.wait_for_function('calls.length===1')
    page.evaluate('async()=>{finish();await pending}')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].path') == f'/api/flight-board?{kind}={id}'
    assert page.evaluate('renders[0]===value')
    assert page.evaluate('renders[0].transfer_lane.phases[0].planned')
    assert page.evaluate('renders[0].waves[0].phases[0].wave_tooltip.text') == 'Evidence'


def install_managed_api(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    script(page, 'console-freshness.js')
    page.evaluate("""()=>{window.$=s=>document.querySelector(s);window.selectedSource='64';
      window.raijinSelectedProjectId='2';window.raijinLocale=()=> 'pt-BR';window.calls=[];
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.fetch=async path=>{calls.push(path);return new Response(JSON.stringify(value),{headers:
        calls.length===1?{'X-Raijin-Read-Version':'42','X-Raijin-Read-State':'AVAILABLE',
          'X-Raijin-Read-Computed-At':'2026-11-15T12:00:00Z'}:{}})}
    }""")
    install(page)
    shell = Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])


def test_capture_header_guard_recovers_on_published_data_only(page):
    install_managed_api(page)
    page.clock.install()
    page.evaluate("""()=>{
      RaijinPanelReads.sourceTimings.start(64);
      window.apiErrorMessage=message=>message;
      window.fetch=async path=>{
        calls.push(path);
        if(calls.length>1) return new Response(JSON.stringify(value),{headers:{
          'X-Raijin-Reader-Mode':'PERSISTED',
          'X-Raijin-Read-Version':'43','X-Raijin-Read-State':'AVAILABLE',
          'X-Raijin-Read-Computed-At':'2026-11-15T12:01:00Z'}});
        return new Response(JSON.stringify({detail:'Unavailable'}),{status:503,
          headers:{'X-Raijin-Error-Code':'FLIGHT_CAPTURE_INCOMPLETE'}});
      };
    }""")
    assert not page.evaluate('loadFlightBoard(context())')
    assert 'cobertura completa' in page.locator('[data-panel-read-error]').inner_text()
    page.clock.fast_forward(6100)
    page.wait_for_function('renders.length===1')
    assert page.evaluate('calls') == ['/api/flight-board?source_id=64&managed_read=true',
                                      '/api/flight-board?source_id=64&published_only=true&managed_read=true']
    assert 'Versão 43' in page.locator('[data-flight-board-stamp]').get_attribute('data-popup-text')
    assert not page.locator('[data-panel-read-error]').count()
    samples = page.evaluate('RaijinPanelReads.sourceTimings.stop().samples')
    assert [(s['panel'], s['outcome'], s.get('mode')) for s in samples] == [
        ('flight-board', 'error', None), ('flight-board', 'ok', 'PERSISTED')]
    assert 'displayMs' not in samples[0]
    assert samples[1]['displayMs'] >= samples[1]['totalMs']


@pytest.mark.parametrize('denied', [False, True])
def test_managed_api_uses_publication_headers_and_clears_stamp_on_legacy_response(page, denied):
    install_managed_api(page)
    assert page.evaluate('loadFlightBoard(context(),{initial:true})')
    stamp = page.locator('[data-flight-board-stamp]')
    details = stamp.get_attribute('data-popup-text')
    assert 'Versão 42' in details and '15/11/2026' in details
    if denied:
        page.evaluate("""()=>{
          consoleAuthenticationRequired=code=>code==='AUTH_REQUIRED';
          fetch=async()=>new Response(JSON.stringify({code:'AUTH_REQUIRED'}),{status:401});
        }""")
        assert not page.evaluate('refreshFlightBoard()')
        assert not stamp.count()
        assert not page.locator('[data-wave-id]').count()
        assert 'source-64' not in page.locator('#flight-board-title').inner_text()
        page.evaluate("""()=>{closeFlightBoardModal();fetch=()=>new Promise(()=>{});loadFlightBoard(context())}""")
        assert not page.locator('[data-flight-board-previous]').count()
        return
    assert page.evaluate('refreshFlightBoard()')
    assert 'Gerada em' in stamp.get_attribute('data-popup-text') and 'Versão' not in stamp.get_attribute('data-popup-text')
    assert page.evaluate('calls') == ['/api/flight-board?source_id=64&managed_read=true'] * 2


def test_publication_follows_response_not_render_clock_or_latest_network_reply(page):
    install(page)
    page.evaluate("""async()=>{
      const headers=version=>new Headers({'X-Raijin-Read-Version':version,
        'X-Raijin-Read-State':'AVAILABLE','X-Raijin-Read-Computed-At':'2026-11-10T12:00:00Z'});
      const late={...value,source_id:65};
      window.api=async()=>{RaijinFlightPublication.record(value,headers('700'));
        RaijinFlightPublication.record(late,headers('800'));return value};
      await loadFlightBoard(context(),{initial:true});
    }""")
    stamp = page.locator('[data-flight-board-stamp]')
    assert 'Versão 700' in stamp.get_attribute('data-popup-text')
    assert '10/11/2026' in stamp.get_attribute('data-popup-text')
    page.evaluate("""async()=>{
      api=async()=>{const d={...value};RaijinFlightPublication.record(d,
        new Headers({'X-Raijin-Read-Version':'701','X-Raijin-Read-State':'STALE',
        'X-Raijin-Read-Computed-At':'2026-11-11T12:00:00Z'}));return d};
      await refreshFlightBoard();
    }""")
    assert 'Desatualizada · Versão 701' in stamp.inner_text()
    assert page.evaluate('renders.length') == 1
    page.evaluate("""()=>{closeFlightBoardModal();api=()=>new Promise(()=>{});
      loadFlightBoard(context(),{initial:true})}""")
    assert stamp.count() == 0
    assert 'Versão 701' in page.locator('[data-flight-board-previous]').inner_text()
    page.evaluate('closeFlightBoardModal()')


def test_automatic_recovery_owns_busy_state_and_coalesces_refresh(page):
    opened(page)
    page.clock.install()
    page.evaluate("""async()=>{
      api=async()=>{calls.push({});if(calls.length===2)throw Object.assign(Error('Retry'),{status:503});
        return new Promise(resolve=>window.finish=()=>resolve(value))};
      await refreshFlightBoard();
      document.dispatchEvent(new Event('raijin:flight-board-resync'));
    }""")
    page.clock.fast_forward(6100)
    page.wait_for_function('calls.length===3')
    assert page.locator('#flight-board-refresh').is_disabled()
    assert page.locator('#flight-board-content').get_attribute('aria-busy') == 'true'
    page.evaluate('async()=>{const shared=refreshFlightBoard();finish();await shared}')
    assert page.evaluate('calls.length') == 3
    assert page.locator('#flight-board-refresh').is_enabled()
    assert page.locator('[data-flight-board-stale],[data-panel-read-error]').count() == 0


def test_refresh_error_preserves_confirmed_chart_with_backoff_and_manual_recovery(page):
    opened(page)
    page.evaluate('''async()=>{api=async()=>{calls.push({});throw Error('503 preparing')};
      await refreshFlightBoard();await refreshFlightBoard({background:true})}''')
    assert page.evaluate('calls.length') == 2
    assert page.locator('[data-wave-id="109"]').count() == 1
    assert '503 preparing' in page.locator('[data-panel-read-error]').inner_text()
    assert page.evaluate('errors.length') == 0
    page.evaluate('''async()=>{api=async()=>{calls.push({});return {...value,waves:[{wave_id:110,pipeline_run_id:17}]}};
      await refreshFlightBoard()}''')
    assert page.evaluate('calls.length') == 3
    assert page.locator('[data-panel-read-error]').count() == 0
    assert page.locator('[data-wave-id="110"]').count() == 1


@pytest.mark.parametrize('initial', [True, False])
def test_slow_read_keeps_waiting_and_renders_late_response(page, initial):
    if initial:
        install(page)
    else:
        opened(page)
    page.clock.install()
    page.evaluate('''initial=>{window.pending=initial?loadFlightBoard(context(),{initial:true}):refreshFlightBoard()}''', initial)
    page.clock.run_for(20)
    expected = 1 if initial else 2
    assert page.evaluate('calls.length') == expected
    page.clock.fast_forward(45001)
    assert not page.evaluate('calls.at(-1).signal.aborted')
    assert page.locator('[data-panel-read-error]').count() == 0
    page.clock.fast_forward(75000)
    assert 'demorando' in page.get_by_role('status').inner_text()
    page.clock.fast_forward(180000)
    assert 'pendente' in page.get_by_role('status').inner_text()
    page.evaluate('async()=>{finish();await pending}')
    assert page.evaluate('renders.length') == 1
    assert page.locator('#flight-board-refresh').is_enabled()
    assert page.locator('[data-panel-read-error]').count() == 0
    assert page.evaluate('calls.length') == expected


@pytest.mark.parametrize('change', [
    "value={...value,waves:[]}", "value={...value,source_id:999}",
    "value={...value,waves:[value.waves[0],value.waves[0]]}",
    "value={...value,waves:[{wave_id:0}]}", "value={...value,waves:'invalid'}",
])
def test_incompatible_or_empty_initial_response_has_retry_not_an_endless_spinner(page, change):
    install(page)
    page.evaluate(change)
    page.evaluate('window.pending=loadFlightBoard(context(),{initial:true});undefined')
    page.wait_for_function('calls.length===1')
    page.evaluate('async()=>{finish();await pending}')
    assert page.locator('.flight-board-loading').count() == 0
    assert page.evaluate('renders.length') == 0
    assert page.evaluate('errors.length') == 1
    assert page.locator('#flight-board-refresh').is_enabled()
    assert page.locator('[data-panel-read-error]').count() == 1


@pytest.mark.parametrize('path', ['https://example.com/', '/api/flight-board?source_id=64&run_id=17',
    '/api/flight-board?source_id=0', '/api/flight-board?project_id=9007199254740992'])
def test_context_cannot_be_an_arbitrary_or_ambiguous_request(page, path):
    install(page)
    result = page.evaluate('''path=>{try{loadFlightBoard({...context(),path},{initial:true});return false}
      catch(error){return error instanceof TypeError}}''', path)
    assert result is True
    assert page.evaluate('calls.length') == 0


def test_all_inline_scripts_parse_and_component_is_loaded_after_renderers(page):
    source = Path('app/static/index.html').read_text()
    import re
    scripts = re.findall(r'<script(?:\s[^>]*)?>(.*?)</script>', source, re.S | re.I)
    page.evaluate('scripts=>scripts.forEach(source=>new Function(source))', scripts)
    assert source.index('function renderFlightBoardModal') < source.index('/static/console-flight-board.js')
    assert source.index('/static/console-panel-reads.js') < source.index('/static/console-flight-board.js')
    assert 'showFlightBoardWithDefaultTitle' not in source
    assert 'showPipelineHistoryFlightBoardWithPhaseTooltips' not in source


@pytest.mark.parametrize('scope', ['global', 'source', 'run'])
def test_existing_public_entry_points_keep_scope_title_and_a_single_get(page, scope):
    install(page)
    source = Path('app/static/index.html').read_text()
    start = source.index('  async function showFlightBoard(sourceId=null){')
    page.add_script_tag(content=source[start:source.index('</script>', start)])
    page.evaluate('''()=>{window.flightBoardSourceId=64;window.sources=[{id:64,name:'source-64'}];
      window.selected=()=>String(raijinSelectedProjectId||'');
      window.select={options:[{textContent:'Projeto dois'}],selectedIndex:0}}''')
    if scope == 'source':
        page.evaluate("raijinSelectedProjectId=''")
    if scope == 'global':
        page.evaluate('value.source_id=null;value.project_id=null')
    page.evaluate('''scope=>{window.pending=scope==='run'?showPipelineHistoryFlightBoard(17):showFlightBoard(scope==='source'?64:null)}''', scope)
    page.wait_for_function('calls.length===1')
    page.evaluate('async()=>{finish();await pending}')
    expected = {'global': '/api/flight-board', 'source': '/api/flight-board?source_id=64', 'run': '/api/flight-board?run_id=17'}[scope]
    assert page.evaluate('calls[0].path') == expected
    assert page.evaluate('calls.length') == 1 and page.evaluate('renders.length') == 1
    assert page.evaluate('calls.every(call=>call.method==null)')
    assert {'global': 'todas as sources', 'source': 'Inventário de bordo', 'run': 'execução #17'}[scope] in page.locator('#flight-board-title').inner_text()


def test_manual_recovery_after_real_error_clears_warning(page):
    opened(page)
    page.evaluate("api=async()=>{calls.push({});throw Error('banco indisponível')};refreshFlightBoard()")
    assert page.locator('[data-panel-read-error]').count() == 1
    page.evaluate('''async()=>{api=async()=>{calls.push({});return {...value,waves:[{wave_id:110,pipeline_run_id:17}]}};
      await refreshFlightBoard()}''')
    assert page.locator('[data-panel-read-error]').count() == 0
    assert page.locator('[data-wave-id="110"]').count() == 1
    assert page.evaluate('calls.length') == 3
    assert page.locator('#flight-board-refresh').is_enabled()


def test_context_change_without_event_still_cannot_reuse_the_old_inflight_read(page):
    install(page)
    page.evaluate('''()=>{window.finishes=[];api=(path,options)=>{calls.push({path,signal:options.signal});
      return new Promise(resolve=>finishes.push(resolve))};
      window.oldRead=loadFlightBoard(context(),{initial:true})}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{raijinSelectedProjectId='3';window.newRead=loadFlightBoard(context())}''')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].signal.aborted')
    page.evaluate('''async()=>{finishes[1]({...value,waves:[{wave_id:110,pipeline_run_id:17}]});await newRead;
      finishes[0](value);await oldRead}''')
    assert page.locator('[data-wave-id="110"]').count() == 1
    assert page.locator('[data-wave-id="109"]').count() == 0


def test_english_slow_notice_does_not_cancel_the_read(page):
    install(page)
    page.evaluate("raijinLocale=()=> 'en-US'")
    page.clock.install()
    page.evaluate('window.pending=loadFlightBoard(context(),{initial:true});undefined')
    page.clock.run_for(20)
    page.clock.fast_forward(120001)
    assert 'Preparation is taking longer' in page.locator('#flight-board-modal').inner_text()
    page.evaluate("()=>{raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))}")
    assert 'A preparação está demorando' in page.locator('#flight-board-modal').inner_text()
    assert not page.evaluate('calls[0].signal.aborted')
    assert page.evaluate('calls.length') == 1
    page.evaluate('async()=>{finish();await pending}')
