"""The notification history is paged, stable and independent of health reads."""

import json
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script, install_routing

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.fixture
def notifications(page):
    page.evaluate("""() => {
      $('#view-queue').id='view-dashboard';
      $('#view-dashboard').innerHTML=`<section id="notification-center">
        <select id="notification-center-severity"><option value="">All</option><option value="ERROR">Errors</option></select>
        <select id="notification-center-period"><option value="24">24h</option><option value="168">7d</option></select>
        <button id="notification-center-refresh">Refresh</button>
        <div id="notification-center-list">Preparing</div><button id="notification-center-more" class="hidden">More</button></section>`;
      window.raijinLocale=()=> 'pt-BR';
      window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
      window.rows=Array.from({length:20},(_,i)=>({id:100-i,kind:'TASK_FAILED',severity:'ERROR',
        message:'Message '+i,source_id:1,source_name:'Source',wave_id:64,wave_name:'Wave',created_at:'2026-12-02T12:00:00Z'}));
      window.api=async(path,options)=>{calls.push(path);return structuredClone(rows)};
      window.report=async id=>calls.push('report:'+id);
    }""")
    page.add_style_tag(content=".hidden{display:none}#notification-center-list{height:180px;overflow:auto}.notification-center-item{height:100px}")
    script(page, "console-panel-reads.js")
    script(page, "notification-center.js")
    return page


def test_refresh_retains_rows_focus_scroll_and_noop_dom(notifications):
    notifications.evaluate("raijinRefreshNotificationCenter()")
    notifications.evaluate("""() => {
      $('#notification-center-list article').dataset.sentinel='kept';
      $('#notification-center-list [data-wave-id]').focus();$('#notification-center-list').scrollTop=90;
      return raijinRefreshNotificationCenter();
    }""")
    assert notifications.locator('[data-sentinel="kept"]').count() == 1
    assert notifications.locator('[data-notification-id="100"] [data-wave-id]:focus').count() == 1
    assert notifications.locator('#notification-center-list').evaluate('node=>node.scrollTop') == 90
    notifications.evaluate("rows[0].message='Updated';raijinRefreshNotificationCenter()")
    assert notifications.locator('[data-notification-id="100"] [data-wave-id]:focus').count() == 1
    assert notifications.locator('#notification-center-list').evaluate('node=>node.scrollTop') == 90
    assert 'Updated' in notifications.locator('[data-notification-id="100"]').inner_text()


def test_language_switch_keeps_pagination_focus_and_original_event_text(notifications):
    catalogs = {locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text()) for locale in ('en-US','pt-BR')}
    notifications.evaluate("""catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,args={})=>(catalogs[locale][key]||key).replace(/{{([a-z]+)}}/gi,(_,name)=>args[name]??'');
    }""", catalogs)
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""()=>{rows=rows.map(item=>({...item,id:item.id-20}));
      return raijinRefreshNotificationCenter({append:true})}""")
    wave = notifications.locator('[data-notification-id="100"] [data-wave-id]')
    wave.focus()
    calls = notifications.evaluate('calls.length')
    notifications.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert notifications.locator('.notification-center-item').count() == 40
    assert notifications.locator('.notification-center-level').first.inner_text() == 'Error'
    assert notifications.locator('[data-notification-id="100"] p').inner_text() == 'Message 0'
    assert wave.evaluate('node=>node===document.activeElement')
    assert notifications.evaluate('calls.length') == calls
    notifications.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert notifications.locator('.notification-center-level').first.inner_text() == 'Erro'


def test_slow_refresh_does_not_empty_list_and_identical_requests_coalesce(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""() => {
      window.api=(path,options)=>{calls.push(path);window.signal=options.signal;return new Promise(resolve=>window.finish=resolve)};
      window.first=raijinRefreshNotificationCenter();window.second=raijinRefreshNotificationCenter();
    }""")
    assert notifications.evaluate('first===second')
    assert notifications.locator('.notification-center-item').count() == 20
    assert notifications.evaluate('calls.length') == 2
    notifications.evaluate('finish(rows);first')
    assert notifications.locator('.notification-center-item').count() == 20


def test_slow_notifications_keep_data_until_late_response(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.clock.install()
    notifications.evaluate('''() => {api=(path,options)=>{calls.push(path);window.signal=options.signal;
      return new Promise(resolve=>window.finish=resolve)};window.pending=raijinRefreshNotificationCenter()}''')
    notifications.wait_for_function('calls.length===2')
    notifications.clock.fast_forward(120001)
    assert 'ainda estão' in notifications.get_by_role('status').inner_text()
    assert not notifications.evaluate('signal.aborted')
    assert notifications.locator('.notification-center-item').count() == 20
    notifications.clock.fast_forward(180000)
    assert 'pendentes' in notifications.get_by_role('status').inner_text()
    notifications.evaluate('finish(rows);pending')
    assert notifications.get_by_role('status').count() == 0


def test_first_notification_failure_does_not_claim_old_data_was_retained(notifications):
    notifications.evaluate("api=async()=>{throw Error('falha real')};raijinRefreshNotificationCenter()")
    message=notifications.locator('[data-notification-read-error]').inner_text()
    assert 'Notificações indisponíveis.' in message
    assert 'dados anteriores preservados' not in message


def test_background_hints_during_read_are_coalesced_into_one_followup(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate('''() => {window.pending=[];api=(path,options)=>new Promise(resolve=>pending.push({path,options,resolve}));
      window.read=raijinRefreshNotificationCenter({background:true})}''')
    notifications.wait_for_function('pending.length===1')
    notifications.evaluate('''() => {raijinRefreshNotificationCenter({background:true});raijinRefreshNotificationCenter({background:true})}''')
    notifications.evaluate("pending[0].resolve([{...rows[0],message:'Antiga'}])")
    notifications.wait_for_function('pending.length===2')
    notifications.evaluate("pending[1].resolve([{...rows[0],message:'Atualizada'}])")
    notifications.wait_for_function("document.querySelector('#notification-center-list').textContent.includes('Atualizada')")
    assert notifications.evaluate('pending.length') == 2


def test_actual_sse_reconnect_refreshes_real_notification_center(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate('() => {window.realNotificationRefresh=raijinRefreshNotificationCenter}')
    install_routing(notifications)
    notifications.evaluate('() => {raijinRefreshNotificationCenter=realNotificationRefresh}')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    notifications.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    notifications.evaluate("rows[0].message='Evento recebido após reconexão';stream.onerror();stream.listeners.ready()")
    notifications.wait_for_function("document.querySelector('#notification-center-list').textContent.includes('Evento recebido após reconexão')")
    assert notifications.locator('.notification-center-item').count()==20


def test_background_hint_does_not_cancel_operator_requested_next_page(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate('''() => {window.pending=[];api=(path,options)=>new Promise(resolve=>pending.push({path,options,resolve}))}''')
    notifications.locator('#notification-center-more').click()
    notifications.wait_for_function('pending.length===1')
    notifications.evaluate('() => {raijinRefreshNotificationCenter({background:true})}')
    assert not notifications.evaluate('pending[0].options.signal.aborted')
    notifications.evaluate("pending[0].resolve(rows.map(item=>({...item,id:item.id-20})))")
    notifications.wait_for_function("document.querySelectorAll('.notification-center-item').length===40")
    assert notifications.evaluate('pending.length') == 1


def test_errors_keep_data_and_cursor_with_one_notice_and_background_backoff(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("api=async path=>{calls.push(path);throw Error('timeout')};raijinRefreshNotificationCenter()")
    notifications.evaluate('raijinRefreshNotificationCenter({background:true})')
    notifications.evaluate('raijinRefreshNotificationCenter({background:true})')
    assert notifications.evaluate('calls.length') == 2
    assert notifications.locator('[data-notification-read-error]').count() == 1
    assert notifications.locator('.notification-center-item').count() == 20
    assert notifications.locator('#notification-center-more').is_visible()
    notifications.evaluate('raijinRefreshNotificationCenter()')
    assert notifications.evaluate('calls.length') == 3  # explicit retry bypasses backoff
    notifications.evaluate('api=async()=>rows;raijinRefreshNotificationCenter()')
    assert notifications.locator('[data-notification-read-error]').count() == 0


def test_append_failure_can_retry_same_cursor_and_history_does_not_auto_reset(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("() => {api=async path=>{calls.push(path);throw Error('timeout')}}")
    notifications.locator('#notification-center-more').click()
    notifications.locator('[data-notification-read-error]').wait_for()
    assert notifications.locator('.notification-center-item').count() == 20
    notifications.evaluate("""() => {
      rows=rows.map(item=>({...item,id:item.id-20}));
      window.api=async path=>{calls.push(path);return rows};
    }""")
    notifications.locator('#notification-center-more').click()
    notifications.wait_for_function("document.querySelectorAll('.notification-center-item').length===40")
    paths = notifications.evaluate('calls')
    assert paths[-1] == paths[-2] and 'before_id=81' in paths[-1]
    assert 'before_at=' in paths[-1]
    assert notifications.evaluate('raijinRefreshNotificationCenter({background:true})') is False
    assert notifications.evaluate('calls.length') == 3
    notifications.locator('#notification-center-refresh').click()
    notifications.wait_for_function("document.querySelectorAll('.notification-center-item').length===20")


def test_project_change_does_not_abort_global_notifications(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""() => {
      window.pending=[];window.api=(path,options)=>new Promise(resolve=>pending.push({path,signal:options.signal,resolve}));
      window.oldRead=raijinRefreshNotificationCenter();
    }""")
    notifications.wait_for_function('pending.length===1')
    notifications.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert notifications.evaluate("pending.length===1 && !pending[0].signal.aborted && !pending[0].path.includes('project_id=')")
    notifications.evaluate("pending[0].resolve([{...rows[0],message:'Global event'}]);oldRead")
    assert 'Global event' in notifications.locator('#notification-center-list').inner_text()


def test_hidden_panel_preserves_global_rows_without_requesting_history(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("$('#view-dashboard').classList.remove('active');raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert notifications.evaluate('calls.length') == 1
    assert notifications.locator('.notification-center-item').count() > 0
    notifications.evaluate('raijinRefreshNotificationCenter()')
    assert notifications.evaluate('calls.length') == 1
    notifications.evaluate("$('#view-dashboard').classList.add('active');raijinRefreshNotificationCenter()")
    assert notifications.evaluate('calls.length') == 2
    assert 'project_id=' not in notifications.evaluate('calls.at(-1)')


def test_filter_change_cancels_an_append_without_reintroducing_previous_rows(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""() => {
      window.pending=[];window.api=(path,options)=>new Promise(resolve=>pending.push({path,signal:options.signal,resolve}));
    }""")
    notifications.locator('#notification-center-more').click()
    notifications.wait_for_function('pending.length===1')
    notifications.locator('#notification-center-severity').select_option('ERROR')
    notifications.wait_for_function('pending.length===2')
    assert notifications.evaluate('pending[0].signal.aborted')
    assert notifications.locator('.notification-center-item').count() == 0
    notifications.evaluate("pending[1].resolve([{...rows[0],message:'Filtered'}])")
    notifications.wait_for_function("document.querySelector('.notification-center-item')?.textContent.includes('Filtered')")
    notifications.evaluate("pending[0].resolve([{...rows[0],message:'Obsolete append'}])")
    assert 'Obsolete append' not in notifications.locator('#notification-center-list').inner_text()


def test_removed_event_does_not_move_focus_to_another_event_and_text_is_escaped(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""() => {
      $('#notification-center-list [data-wave-id]').focus();rows.shift();
      rows[0].message='<img src=x onerror="window.injected=true">';
      rows[0].severity='ERROR\" onclick=\"window.injected=true';
      return raijinRefreshNotificationCenter();
    }""")
    assert notifications.locator('#notification-center-list button:focus').count() == 0
    assert notifications.locator('#notification-center-list img').count() == 0
    assert notifications.evaluate('window.injected===undefined')
    assert notifications.locator('.notification-center-item').first.evaluate("node=>node.classList.contains('notification-center-info')")


def test_current_wave_link_keeps_manual_report_action(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.locator('[data-notification-id="100"] [data-wave-id]').click()
    assert notifications.evaluate('calls.at(-1)') == 'report:64'


def test_repeated_cursor_never_appends_duplicate_events_or_loops(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.locator('#notification-center-more').click()
    notifications.locator('#notification-center-more').wait_for(state='hidden')
    assert notifications.locator('.notification-center-item').count() == 20
    assert notifications.evaluate('calls.length') == 2


def test_hidden_document_aborts_and_late_response_cannot_change_preserved_data(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    notifications.evaluate("""() => {
      window.api=(path,options)=>{window.signal=options.signal;return new Promise(resolve=>window.finish=resolve)};
      window.read=raijinRefreshNotificationCenter();
    }""")
    notifications.wait_for_function('typeof signal!=="undefined"')
    notifications.evaluate("""() => {
      Object.defineProperty(document,'hidden',{configurable:true,value:true});
      document.dispatchEvent(new Event('visibilitychange'));
    }""")
    assert notifications.evaluate('signal.aborted')
    notifications.evaluate("finish([{...rows[0],message:'Late hidden result'}]);read")
    assert notifications.locator('.notification-center-item').count() == 20
    assert 'Late hidden result' not in notifications.locator('#notification-center-list').inner_text()
    notifications.evaluate("""() => {
      Object.defineProperty(document,'hidden',{configurable:true,value:false});api=async()=>rows;
      return raijinRefreshNotificationCenter();
    }""")
    assert notifications.locator('.notification-center-item').count() == 20


@pytest.mark.parametrize('occupied', [1, 2])
def test_leaving_status_releases_or_withdraws_read_without_waiting_for_transport(notifications, occupied):
    page = notifications
    page.evaluate('raijinRefreshNotificationCenter()')
    page.evaluate("""occupied => {
      window.pending=[];
      api=(path,{signal})=>new Promise(resolve=>pending.push({path,signal,resolve}));
      window.startRead=path=>RaijinPanelReads.fetchLong(path,{signal:new AbortController().signal});
      for(let i=0;i<occupied;i++)startRead('/other/'+i);
      window.read=raijinRefreshNotificationCenter();
      startRead('/next');
    }""", occupied)
    page.wait_for_function('pending.length===2')
    if occupied == 1:
        assert page.evaluate("pending[1].path.startsWith('/api/events?')")
    page.evaluate("""() => {
      $('#view-dashboard').classList.remove('active');
      document.dispatchEvent(new Event('raijin:view-changed'));
    }""")
    if occupied == 2:
        page.evaluate('pending[1].resolve([])')
    else:
        assert page.evaluate('pending[1].signal.aborted')
    page.wait_for_function("pending.length===3 && pending[2].path==='/next'")
    assert page.evaluate('read') is False
    page.evaluate("""() => {
      pending.forEach(p=>p.resolve([]));
      $('#view-dashboard').classList.add('active');
      api=async()=>[{...rows[0],message:'Atualizada'}];
      return raijinRefreshNotificationCenter();
    }""")
    assert 'Atualizada' in page.locator('#notification-center-list').inner_text()
    assert page.evaluate('pending.length') == 3


@pytest.mark.parametrize('damage', ['duplicate', 'timestamp', 'wave'])
def test_invalid_notification_append_preserves_cursor_and_previous_page(notifications, damage):
    page = notifications
    page.evaluate('raijinRefreshNotificationCenter()')
    page.evaluate("""damage => {
      rows=rows.map(item=>({...item,id:item.id-20}));
      const broken=structuredClone(rows);
      if(damage==='duplicate')broken[1].id=broken[0].id;
      if(damage==='timestamp')broken.at(-1).created_at='invalid';
      if(damage==='wave')broken[0].wave_id=-1;
      api=async path=>{calls.push(path);return broken};
    }""", damage)
    page.locator('#notification-center-more').click()
    page.locator('[data-notification-read-error]').wait_for()
    assert page.locator('.notification-center-item').count() == 20
    page.evaluate("() => {api=async path=>{calls.push(path);return rows}}")
    page.locator('#notification-center-more').click()
    page.wait_for_function("document.querySelectorAll('.notification-center-item').length===40")
    assert page.evaluate('calls[1]===calls[2]')


def test_malformed_page_is_not_displayed_as_an_empty_history(notifications):
    notifications.evaluate('raijinRefreshNotificationCenter()')
    assert notifications.evaluate('api=async()=>({});raijinRefreshNotificationCenter()') is False
    assert notifications.locator('.notification-center-item').count() == 20
    assert notifications.locator('[data-notification-read-error]').count() == 1
