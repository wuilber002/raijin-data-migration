"""Real session UI/coordinator: bounded pages, no administrative fanout."""
import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page,script

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
SOURCE=Path('app/static/console-auth-ui.js').read_text()


def install(page,*,settings=False):
    page.add_style_tag(content='.hidden{display:none}')
    page.evaluate(r'''()=>{
      document.body.innerHTML='<div id="health"><div class="platform-health-metric"></div><div class="platform-health-metric"><div class="platform-health-secondary"></div></div></div>';
      window.t=(value,options={})=>value.replace(/\{\{(\w+)\}\}/g,(_,key)=>options[key]??key);
      window.openModal=selector=>document.querySelector(selector).classList.remove('hidden');
      window.closeModal=selector=>document.querySelector(selector).classList.add('hidden');
      window.intervals=[];window.setInterval=(fn,delay)=>intervals.push({fn,delay});
      window.sessionRow=id=>({id,user_id:77,username:'user <img src=x>',role:'ADMIN',
        is_current:id===20,is_current_user:true,last_seen_at:'2026-12-06T12:00:00Z',expires_at:'2026-12-06T13:00:00Z'});
      window.answer=(path)=>{
        const url=new URL(path,'http://localhost'),next=url.searchParams.get('after');
        if(url.pathname.endsWith('/history')){const page=Number(url.searchParams.get('page')||1);return {items:[sessionRow(page)],page,total:12,total_pages:3,page_size:5,next_cursor:page<3?'h'+page:null,has_more:page<3};}
        return {items:[sessionRow(next?5:20)],total:123,page_size:20,next_cursor:next?null:'second',has_more:!next,
          read_model:{generation:'generation1',availability:'AVAILABLE'}};
      };
      window.api=async(path,options={})=>{calls.push({path,options});return options.method?{}:answer(path)};
    }''')
    script(page,'console-panel-reads.js')
    if not settings:
        prefix=SOURCE[:SOURCE.index('  async function install()')]
        page.add_script_tag(content=prefix+'window.installSessionSummary=installAdminActiveSessionSummary;})();')
        page.evaluate('installSessionSummary()')
        page.wait_for_function("Boolean(document.querySelector('.console-active-sessions-link'))")
    else:
        page.evaluate('''()=>{document.body.insertAdjacentHTML('beforeend',
          '<button data-session-tab="active">Active</button><button data-session-tab="history">History</button><div id="console-active-sessions"></div><div id="console-session-history" class="hidden"></div><div id="console-session-pagination"></div>')}''')
        start=SOURCE.index("    let activeSessionCursor=''");end=SOURCE.index('    const render = async () => {',start)
        helpers="""(()=>{const query=s=>document.querySelector(s),queryAll=s=>[...document.querySelectorAll(s)];
          const apiCall=(...args)=>api(...args),uiText=t,localTime=String,escapeHtml=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
          let sessionTab='active',sessionHistoryPage=1;
        """
        page.add_script_tag(content=helpers+SOURCE[start:end]+'''
          window.reloadSessions=()=>Promise.all([activeSessionReader.load(),historySessionReader.load()]);
          window.backgroundSessions=()=>activeSessionReader.load({background:true});
        })();''')
        page.evaluate('reloadSessions()')


def test_summary_is_one_bounded_page_and_card_uses_total_not_page_length(page):
    install(page)
    assert page.evaluate('calls.map(call=>call.path)')==['/api/admin/active-sessions?limit=20']
    assert '123 sessão' in page.locator('.platform-health-secondary').inner_text()
    assert page.locator('tbody tr').count()==1
    assert page.locator('tbody img').count()==0
    assert page.locator('[data-revoke-active-session]').count()==0  # Current session.
    assert page.evaluate('intervals.map(item=>item.delay)')==[60000]
    page.evaluate("raijinSelectedProjectId='other';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert page.evaluate('calls.length')==1


def test_summary_next_back_and_restart_never_request_the_whole_history(page):
    install(page);page.locator('.console-active-sessions-link').click()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("calls.at(-1).path.includes('after=second')")
    assert page.locator('[data-revoke-active-session="5"]').count()==1
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("calls.at(-1).path==='/api/admin/active-sessions?limit=20'")
    assert page.locator('tbody tr').count()==1
    assert all('limit=20' in path for path in page.evaluate('calls.map(call=>call.path)'))


def test_summary_cancel_aborts_request_and_late_reply_cannot_restore_old_visit(page):
    install(page);page.locator('.console-active-sessions-link').click()
    page.evaluate('''()=>{window.api=(path,options)=>{calls.push({path,options});window.oldSignal=options.signal;
      return new Promise(resolve=>window.finishOld=resolve)}}''')
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function('Boolean(window.finishOld)')
    page.get_by_role('button',name='Fechar',exact=True).click()
    assert page.evaluate('oldSignal.aborted')
    page.evaluate('''()=>{window.api=async(path,options={})=>{calls.push({path,options});return answer(path)}}''')
    page.locator('.console-active-sessions-link').click()
    page.evaluate("finishOld({...answer('/x'),items:[sessionRow(999)]})")
    page.wait_for_function("document.querySelector('#console-active-sessions-modal').classList.contains('hidden')===false")
    assert page.locator('[data-revoke-active-session="999"]').count()==0
    assert page.evaluate('calls.at(-1).path')=='/api/admin/active-sessions?limit=20'


def test_summary_error_preserves_rows_and_offers_explicit_retry_and_first_page(page):
    install(page);page.locator('.console-active-sessions-link').click()
    page.evaluate("()=>{api=async()=>{throw Error('503 preparing')}}")
    page.get_by_role('button',name='Atualizar lista',exact=True).click()
    page.wait_for_function("document.querySelector('[data-panel-read-error]')?.textContent.includes('503 preparing')")
    assert page.locator('tbody tr').count()==1
    assert page.get_by_role('button',name='Primeira página',exact=True).is_visible()
    page.evaluate('()=>{api=async path=>answer(path)}')
    page.get_by_role('button',name='Primeira página',exact=True).click()
    page.wait_for_function("!document.querySelector('[data-panel-read-error]')")


def test_settings_history_page_reads_only_history_and_active_navigation_is_keyset(page):
    install(page,settings=True)
    assert page.evaluate('calls.map(call=>call.path)')==[
        '/api/admin/sessions?active_only=true&limit=5','/api/admin/sessions/history?page=1&page_size=5']
    page.locator('[data-session-tab="history"]').click()
    page.locator('[data-session-history-page="2"]').click()
    page.wait_for_function("calls.at(-1).path.includes('page=2')")
    assert page.evaluate('calls.length')==3
    assert page.locator('#console-session-history tbody tr').count()==1
    page.locator('[data-session-tab="active"]').click()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("calls.at(-1).path.includes('after=second')")
    assert page.evaluate('calls.length')==4
    assert not page.evaluate("calls.some(call=>/auth-audit|admin\\/users|updates|web-bind/.test(call.path))")


def test_settings_revoke_posts_to_authoritative_action_then_refreshes_only_session_pages(page):
    install(page,settings=True)
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('[data-session=\"5\"]'))")
    page.locator('[data-session="5"]').click()
    page.wait_for_function("calls.filter(call=>call.options.method==='POST').length===1")
    page.wait_for_function('calls.length===6')
    assert page.evaluate("calls.find(call=>call.options.method==='POST').path")=='/api/admin/sessions/5/revoke'
    assert not page.evaluate("calls.some(call=>/auth-audit|admin\\/users|updates|web-bind/.test(call.path))")


def test_settings_failed_refresh_retains_rows_and_background_has_backoff(page):
    install(page,settings=True)
    page.evaluate("api=async path=>{calls.push({path});throw Error('503 unavailable')};reloadSessions()")
    assert page.locator('#console-active-sessions tbody tr').count()==1
    assert page.locator('#console-session-history tbody tr').count()==1
    before=page.evaluate('calls.length');page.evaluate('backgroundSessions()')
    assert page.evaluate('calls.length')==before
    assert page.locator('[data-panel-read-error]').count()==2


def test_summary_loading_and_new_controls_follow_the_selected_language(page):
    import json
    install(page);page.locator('.console-active-sessions-link').click()
    catalog=json.loads(Path('app/static/locales/en-US.json').read_text())
    page.evaluate(r'''catalog=>{
      window.raijinLocale=()=> 'en-US';window.t=(value,options={})=>(catalog[value]||value)
        .replace(/\{\{(\w+)\}\}/g,(_,key)=>options[key]??key);
      document.dispatchEvent(new Event('raijin:language-changed'));
    }''',catalog)
    assert page.get_by_role('button',name='First page',exact=True).is_visible()
    assert page.get_by_role('button',name='Refresh list',exact=True).is_visible()
    assert page.get_by_role('button',name='Next page',exact=True).is_visible()
    assert page.get_by_role('navigation',name='Active session pagination').is_visible()
