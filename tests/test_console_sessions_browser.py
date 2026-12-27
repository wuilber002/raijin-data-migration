"""Real session UI/coordinator: bounded pages, no administrative fanout."""
import json
import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page,script

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
SOURCE=Path('app/static/console-auth-ui.js').read_text()
# The isolated render excerpts run outside install(), which normally supplies
# the authenticated role and the queue timeline form/reader.
ADMIN_CONTEXT = """const consoleRole='ADMIN', timelineReader={load(){},reset(){}},
    timelineForm={querySelector:()=>({})};"""


def test_profile_can_close_during_loading_and_ignore_previous_result(page):
    start = SOURCE.index('    const profileModal =')
    end = SOURCE.index('    profileModal.querySelector("#console-profile-form").addEventListener', start)
    page.evaluate("""()=>{window.calls=[];window.api=(path,options)=>new Promise(
        (resolve,reject)=>calls.push({path,options,resolve,reject}))}""")
    script(page,'console-panel-reads.js')
    page.add_script_tag(content="""(()=>{const apiCall=window.api,uiText=String,identity={user:{}},
      applyAuthTranslations=()=>{},closeUserMenu=()=>{},profile=document.createElement('button'),
      escapeHtml=String,localTime=String;
      window.showProfile=()=>profile.click();
    """ + SOURCE[start:end] + "})();")
    page.evaluate("showProfile()")
    page.wait_for_function("calls.length===1")
    modal = page.locator('#console-profile-modal')
    assert modal.evaluate("node=>!node.classList.contains('hidden')")
    assert modal.locator('[name=first_name]').is_disabled()
    page.evaluate("document.querySelector('[data-close-profile]').click()")
    assert page.evaluate("calls[0].options.signal.aborted")
    page.evaluate("showProfile()")
    page.wait_for_function("calls.length===2")
    page.evaluate("calls[1].resolve({username:'current',first_name:'New'})")
    name = modal.locator('[name=first_name]')
    name.fill('Edited')
    page.evaluate("calls[0].resolve({username:'old',first_name:'Old'})")
    assert name.input_value() == 'Edited'
    assert name.evaluate("node=>document.activeElement===node")
    page.evaluate("document.querySelector('[data-close-profile]').click();showProfile()")
    page.wait_for_function("calls.length===3")
    page.evaluate("calls[2].reject(new Error('Offline'))")
    page.wait_for_function("document.querySelector('#console-profile-message').textContent==='Offline'")
    assert name.is_disabled()
    page.evaluate("document.querySelector('[data-close-profile]').click();showProfile()")
    page.wait_for_function("calls.length===4")
    page.evaluate("""window.confirm=()=>true;calls[3].resolve({username:'current',
        mfa_authenticators:[{id:4,label:'Device'}]})""")
    modal.locator('[data-remove-mfa]').click()
    assert page.evaluate("calls[4].options.method") == 'DELETE'
    page.evaluate("document.querySelector('[data-close-profile]').click();calls[4].resolve({})")
    assert page.evaluate("calls.length") == 5
    assert modal.evaluate("node=>node.classList.contains('hidden')")


def test_security_alerts_coalesce_managed_reads_and_preserve_existing_alerts(page):
    start=SOURCE.index('  const installAdminSecurityAlerts =')
    end=SOURCE.index('  const installAdminActiveSessionSummary =', start)
    page.evaluate('''()=>{window.calls=[];window.rendered=[];window.setInterval=()=>0;
      window.renderTopAlerts=rows=>rendered.push(rows);
      window.RaijinPanelReads={fetchLong:(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}}''')
    page.add_script_tag(content='''(()=>{const localTime=String,uiText=(text,values={})=>text.replace(/\\{\\{(\\w+)\\}\\}/g,(_,key)=>values[key]??key);
      '''+SOURCE[start:end]+'''window.installSecurity=installAdminSecurityAlerts;})();''')
    page.evaluate('installSecurity();window.renderTopAlerts([["existing","warning","preserved"]])')
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].options.managedRead') is True
    assert page.evaluate('rendered.at(-1)[0][0]') == 'existing'
    page.evaluate('''calls[0].resolve({window_seconds:300,bootstrap_required:false,active_lockouts:0,
      failed_logins:5,authorization_denied:0,denied_alert_threshold:5})''')
    page.wait_for_function("rendered.at(-1).some(row=>row[0]==='auth-login-failures')")
    assert page.evaluate('rendered.at(-1)[0][0]') == 'existing'


def test_security_alerts_retry_real_coordinator_and_reject_incomplete_summary(page):
    start=SOURCE.index('  const installAdminSecurityAlerts =')
    end=SOURCE.index('  const installAdminActiveSessionSummary =', start)
    page.evaluate('''()=>{window.calls=[];window.rendered=[];window.setInterval=fn=>{window.refreshSecurity=fn;return 0};
      window.renderTopAlerts=rows=>rendered.push(rows);Math.random=()=>0;
      const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms===5000?(window.retrySecurity=fn,original(()=>{},ms)):original(fn,ms,...args);
      window.api=async(path,options)=>{calls.push({path,options});return calls.length===1
        ? {raijin_async_read:{state:'WAITING',retry_after_seconds:5}}
        : calls.length===2 ? {window_seconds:300,bootstrap_required:false,active_lockouts:0,
            failed_logins:5,authorization_denied:0,denied_alert_threshold:5} : {}}}''')
    script(page,'console-panel-reads.js')
    page.add_script_tag(content='''(()=>{const localTime=String,uiText=(text,values={})=>text.replace(/\\{\\{(\\w+)\\}\\}/g,(_,key)=>values[key]??key);
      '''+SOURCE[start:end]+'''window.installSecurity=installAdminSecurityAlerts;})();''')
    page.evaluate('installSecurity();window.renderTopAlerts([["existing","warning","preserved"]])')
    page.wait_for_function('typeof retrySecurity === "function"')
    assert page.evaluate('calls[0].options.managedRead') is True
    assert page.evaluate('rendered.at(-1).length') == 1
    page.evaluate('retrySecurity()')
    page.wait_for_function("rendered.at(-1).some(row=>row[0]==='auth-login-failures')")
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.evaluate('calls.length') == 2
    page.evaluate("refreshSecurity()")
    page.wait_for_function('calls.length === 3')
    page.evaluate('window.renderTopAlerts([["existing","warning","preserved"]])')
    assert page.evaluate("rendered.at(-1).some(row=>row[0]==='auth-login-failures')") is True


def test_security_alerts_show_wait_failure_and_last_received_until_recovery(page):
    start=SOURCE.index('  const installAdminSecurityAlerts =')
    end=SOURCE.index('  const installAdminActiveSessionSummary =', start)
    page.evaluate('''()=>{window.calls=[];window.rendered=[];window.timers=new Map();let next=0;
      window.setInterval=fn=>{window.refreshSecurity=fn;return 0};
      const original=setTimeout,clear=clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=120000?(timers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||clear(id);
      window.renderTopAlerts=rows=>rendered.push(rows);
      window.RaijinPanelReads={fetchLong:()=>new Promise((resolve,reject)=>calls.push({resolve,reject}))}}''')
    page.add_script_tag(content='''(()=>{const localTime=()=>"TEST-TIME",uiText=(text,values={})=>text.replace(/\\{\\{(\\w+)\\}\\}/g,(_,key)=>values[key]??key);
      '''+SOURCE[start:end]+'''window.installSecurity=installAdminSecurityAlerts;})();''')
    page.evaluate('installSecurity();window.renderTopAlerts([["existing","warning","preserved"]])')
    page.evaluate("[...timers.values()].find(item=>item.ms===120000).fn()")
    assert page.evaluate("rendered.at(-1).some(row=>row[0]==='auth-summary-pending')")
    page.evaluate('''calls[0].resolve({window_seconds:300,bootstrap_required:false,active_lockouts:0,
      failed_logins:5,authorization_denied:0,denied_alert_threshold:5})''')
    page.wait_for_function("rendered.at(-1).some(row=>row[0]==='auth-login-failures')")
    assert page.evaluate('timers.size')==0
    page.evaluate("refreshSecurity();calls[1].reject(Error('offline'))")
    page.wait_for_function("rendered.at(-1).some(row=>row[0]==='auth-summary-unavailable')")
    assert page.evaluate("rendered.at(-1).find(row=>row[0]==='auth-summary-unavailable')[2].includes('TEST-TIME')")
    assert page.evaluate("rendered.at(-1).some(row=>row[0]==='auth-login-failures')")
    assert page.evaluate("rendered.at(-1).some(row=>row[0]==='existing')")
    page.evaluate('''()=>{refreshSecurity();calls[2].resolve({window_seconds:300,bootstrap_required:false,
      active_lockouts:0,failed_logins:0,authorization_denied:0,denied_alert_threshold:5})}''')
    page.wait_for_function("rendered.at(-1).length===1 && rendered.at(-1)[0][0]==='existing'")


def test_initial_security_failure_never_claims_previous_data(page):
    start=SOURCE.index('  const installAdminSecurityAlerts =')
    end=SOURCE.index('  const installAdminActiveSessionSummary =',start)
    page.evaluate('''()=>{window.rendered=[];window.setInterval=()=>0;
      window.renderTopAlerts=rows=>rendered.push(rows);
      window.RaijinPanelReads={fetchLong:()=>Promise.reject(Error('offline'))}}''')
    page.add_script_tag(content='''(()=>{const localTime=String,uiText=text=>text;
      '''+SOURCE[start:end]+'''window.installSecurity=installAdminSecurityAlerts;})();''')
    page.evaluate('installSecurity()')
    page.wait_for_function("rendered.at(-1)?.some(row=>row[0]==='auth-summary-unavailable')")
    assert 'nenhuma resposta' in page.evaluate("rendered.at(-1)[0][2]")


def install(page,*,settings=False):
    page.add_style_tag(content='.hidden{display:none}')
    page.evaluate(r'''()=>{
      document.body.innerHTML='<div id="health"><div class="platform-health-metric"></div><div class="platform-health-metric" data-status-metric="consoles"><div class="platform-health-secondary"></div></div></div>';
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
        start=SOURCE.index("    let activeSessionCursor=''");end=SOURCE.index('    function adminReadNotice(',start)
        helpers=SOURCE[:SOURCE.index('  const installAdminActiveSessionSummary =')] + """
          const query=s=>document.querySelector(s),queryAll=s=>[...document.querySelectorAll(s)];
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
    assert page.evaluate('calls[0].options.managedRead') is True
    assert '123 sessão' in page.locator('.platform-health-secondary').inner_text()
    assert page.locator('tbody tr').count()==1
    assert page.locator('tbody img').count()==0
    assert page.locator('[data-revoke-active-session]').count()==0  # Current session.
    assert page.evaluate('intervals.map(item=>item.delay)')==[60000]
    page.evaluate("raijinSelectedProjectId='other';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('action',['data-revoke-active-session','data-disable-active-user'])
def test_active_session_refresh_preserves_action_only_on_same_session(page, action):
    install(page)
    page.locator('.console-active-sessions-link').click()
    page.evaluate("""async()=>{
      window.ids=[21,22];
      window.api=async path=>({...answer(path),items:ids.map(id=>({...sessionRow(id),is_current_user:false}))});
      await intervals[0].fn();
    }""")
    page.locator(f'[{action}]').nth(1).focus()
    page.evaluate("async()=>{ids.reverse();await intervals[0].fn()}")
    assert page.locator(f'[{action}]').first.evaluate('el=>document.activeElement===el')
    page.evaluate("async()=>{ids=[21];await intervals[0].fn()}")
    assert page.locator('tbody button:focus').count()==0


def test_summary_slow_read_has_no_client_deadline_and_keeps_existing_rows(page):
    install(page);page.locator('.console-active-sessions-link').click()
    page.evaluate('''()=>{window.api=(path,options)=>{calls.push({path,options});
      return new Promise(resolve=>window.finishSlow=resolve)}}''')
    page.get_by_role('button',name='Atualizar lista',exact=True).click()
    page.wait_for_function('typeof finishSlow === "function"')
    assert page.evaluate('calls.at(-1).options.readTimeoutMs') == 0
    assert page.locator('tbody tr').count()==1
    page.evaluate("finishSlow({...answer('/x'),items:[sessionRow(25)]})")
    page.wait_for_function("Boolean(document.querySelector('[data-revoke-active-session=\"25\"]'))")


def test_session_slow_notices_do_not_cancel_request(page):
    install(page);page.locator('.console-active-sessions-link').click()
    page.evaluate('''()=>{
      const original=window.setTimeout,clear=window.clearTimeout;window.slowTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms===120000||ms===300000?(slowTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>slowTimers.has(id)?slowTimers.delete(id):clear(id);
      window.api=(path,options)=>{window.slowSignal=options.signal;return new Promise(resolve=>window.finishSlow=resolve)};
    }''')
    page.get_by_role('button',name='Atualizar lista',exact=True).click()
    page.wait_for_function('slowTimers.size===2')
    page.evaluate('''()=>[...slowTimers.values()].find(timer=>timer.ms===120000).fn()''')
    assert any('demorando' in text for text in page.locator('p[role=status]').all_text_contents())
    page.evaluate('''()=>[...slowTimers.values()].find(timer=>timer.ms===300000).fn()''')
    assert any('pendente' in text for text in page.locator('p[role=status]').all_text_contents())
    assert page.evaluate('slowSignal.aborted') is False
    page.evaluate("finishSlow({...answer('/x'),items:[sessionRow(25)]})")
    page.wait_for_function("Boolean(document.querySelector('[data-revoke-active-session=\"25\"]'))")
    assert page.evaluate('slowTimers.size') == 0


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


def test_settings_refresh_keeps_session_action_and_pagination_focus(page):
    install(page,settings=True)
    page.evaluate("""async()=>{
      window.count=0;
      window.api=async path=>({...answer(path),items:[sessionRow(9)],total:100+(++count)});
      await backgroundSessions();
    }""")
    for selector in ('[data-session="9"]','[data-session-next]'):
        control=page.locator(selector)
        control.focus()
        page.evaluate('backgroundSessions()')
        assert control.evaluate('el=>document.activeElement===el')


def test_settings_session_reads_allow_late_response_without_clearing_rows(page):
    install(page,settings=True)
    page.evaluate('''()=>{window.pendingSessions=[];window.api=(path,options)=>{calls.push({path,options});
      return new Promise(resolve=>pendingSessions.push({path,resolve}))};window.reloading=reloadSessions()}''')
    page.wait_for_function('pendingSessions.length===2')
    assert page.evaluate('calls.slice(-2).every(call=>call.options.readTimeoutMs===0)')
    assert page.locator('#console-active-sessions tbody tr').count()==1
    page.evaluate('''()=>{for(const item of pendingSessions)item.resolve(answer(item.path));return reloading}''')
    assert page.locator('#console-active-sessions tbody tr').count()==1


def test_settings_render_starts_other_reads_without_waiting_for_sessions(page):
    start=SOURCE.index('    const render = async () => {')
    end=SOURCE.index('      const bindForm =',start)
    prefix=ADMIN_CONTEXT+SOURCE[start:end]
    page.add_script_tag(content='''(()=>{
      const activeSessionReader={load:()=>new Promise(()=>{})};
      const historySessionReader={load:()=>new Promise(()=>{})};
      const general={},query=s=>s==='#console-general-section'?general:null;
      const settingsTopicModal={classList:{contains:()=>false},contains:node=>node===general};let sessionTab='active';
      const auditReader={load:()=>new Promise(()=>{})},authPolicyReader={load:()=>new Promise(()=>{})};
      let updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{},renderUpdateStatus=()=>{},renderUsers=()=>{};
      const auditQuery=()=>'';
      const apiCall=async path=>{calls.push({path});return {}};
    '''+prefix+'''return 'other settings available';};window.testRender=render;})();''')
    assert page.evaluate("() => Promise.race([testRender(),new Promise(resolve=>setTimeout(()=>resolve('blocked'),1000))])") == 'other settings available'
    assert len(page.evaluate('calls')) == 3


def test_update_status_starts_without_waiting_for_other_settings(page):
    start=SOURCE.index('    const render = async () => {')
    end=SOURCE.index('      const bindForm =',start)
    prefix=ADMIN_CONTEXT+SOURCE[start:end]
    page.add_script_tag(content='''(()=>{
      const settingsTopicModal=null,query=()=>null;let sessionTab='active',updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{};
      const auditReader={load:()=>{}},authPolicyReader={load:()=>{}};
      const activeSessionReader={load:()=>{}},historySessionReader={load:()=>{}};
      const renderUpdateStatus=state=>window.receivedUpdate=state.state;
      const apiCall=path=>path==='/api/admin/updates'?Promise.resolve({state:'CURRENT'}):new Promise(()=>{});
    '''+prefix+'''return true;};window.testRender=render;})();''')
    page.evaluate('()=>{window.pendingRender=testRender()}')
    page.wait_for_function("window.receivedUpdate==='CURRENT'")


def test_update_action_switches_and_requires_confirmation(page):
    page.set_content('<style>.hidden{display:none}</style><div class="topbar"></div><div id="view-settings"></div><div id="settings-menu-options"></div>')
    page.evaluate("""()=>{
      window.EventSource=undefined;
      Object.defineProperty(window,'sessionStorage',{value:{getItem:()=>null,setItem:()=>{},removeItem:()=>{}}});
      window.raijinLocale=()=> 'pt-BR';window.posts=[];window.state={state:'CURRENT'};
      window.api=async(path,options={})=>{
        if(options.method==='POST')posts.push(path);
        if(path==='/api/admin/updates/check'){
          state.request_id='check-'+posts.length;
          return {request_id:state.request_id};
        }
        if(path==='/api/auth/me')return {enabled:false,user:{id:1,role:'ADMIN'}};
        if(path==='/api/admin/updates')return window.state;
        if(path==='/api/admin/maintenance/preview')return {capability_ready:true};
        return new Promise(()=>{});
      };
    }""")
    script(page,'console-panel-reads.js')
    script(page,'console-auth-ui.js')
    check=page.locator('#console-update-check')
    apply=page.locator('#console-update-apply')
    page.wait_for_function("document.querySelector('#console-update-check')?.getAttribute('aria-label')==='Verificar atualizações'")
    assert check.is_visible() and not apply.is_visible()
    page.evaluate("()=>{window.state={state:'AVAILABLE',request_id:'previous',available_revision:'a'.repeat(40)};void raijinRefreshAdminSettings()}")
    page.wait_for_function("document.querySelector('#console-update-status').textContent.includes('AVAILABLE')")
    assert check.is_visible() and not apply.is_visible()
    check.click()
    apply.wait_for(state='visible',timeout=4000)
    assert not check.is_visible() and apply.is_enabled()
    close=next(line for line in Path('app/static/index.html').read_text().splitlines() if line.startswith('function closeSettingsTopicModal('))
    page.evaluate("""()=>{
      const $=s=>document.querySelector(s);
      document.body.insertAdjacentHTML('beforeend','<div id="settings-topic-modal"><div id="settings-topic-modal-content"></div></div>');
      let activeSettingsTopic=[$('#console-update-section')];
      $('#settings-topic-modal-content').append(...activeSettingsTopic);
    """+close+"""
      closeSettingsTopicModal();
      $('#settings-topic-modal-content').append($('#console-update-section'));
      $('#settings-topic-modal').classList.remove('hidden');
      return raijinRefreshAdminSettings();
    }""")
    assert check.is_visible() and check.is_enabled() and not apply.is_visible()
    check.click()
    apply.wait_for(state='visible',timeout=4000)
    apply.click(timeout=3000)
    page.locator('#console-update-workflow-confirm').wait_for(timeout=4000)
    assert page.evaluate('posts')==['/api/admin/updates/check']*2

    static=Path('app/static')
    script(page,'vendor/i18next-26.0.0.min.js')
    page.evaluate("""async resources=>{
      await i18next.init({lng:'en-US',resources,keySeparator:false,nsSeparator:false,interpolation:{escapeValue:false}});
      window.t=(key,values)=>i18next.t(key,values);
      window.raijinLocale=()=>i18next.language;
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""",{locale:{'translation':json.loads((static/f'locales/{locale}.json').read_text())}
          for locale in ('en-US','pt-BR')})
    confirm=page.locator('#console-update-workflow-confirm')
    assert confirm.inner_text()=='Enter maintenance and update'
    assert page.locator('#console-update-workflow-title').inner_text()=='Confirm update installation'
    assert 'Update impact' in page.locator('#console-update-workflow-content').inner_text()
    assert confirm.is_enabled()
    page.evaluate("""async ()=>{
      await i18next.changeLanguage('pt-BR');
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert confirm.inner_text()=='Entrar em manutenção e atualizar'
    assert page.evaluate('posts')==['/api/admin/updates/check']*2


def test_update_failure_details_follow_language_and_keep_identifiers(page):
    static=Path('app/static')
    script(page,'vendor/i18next-26.0.0.min.js')
    page.evaluate("""async resources=>{
      await i18next.init({lng:'en-US',resources,keySeparator:false,nsSeparator:false,interpolation:{escapeValue:false}});
      window.raijinLocale=()=>i18next.language;
    }""",{locale:{'translation':json.loads((static/f'locales/{locale}.json').read_text())}
          for locale in ('en-US','pt-BR')})
    diagnostic=SOURCE[SOURCE.index('    function updateDiagnostic('):SOURCE.index('    const showUpdateWorkflow =')]
    page.add_script_tag(content='const uiText=(key,values)=>i18next.t(key,values);'+diagnostic)
    reason='Atualização rejeitada: a fila não está drenada — fila de transferências: 1234 unidade(s) de trabalho ativa(s) [source-1].'
    assert '1,234 active work item(s) [source-1]' in page.evaluate('s=>updateDiagnostic(s)',reason)
    assert page.evaluate("updateDiagnostic('Unrecognized details #17')")=='Unrecognized details #17'
    page.evaluate("i18next.changeLanguage('pt-BR')")
    assert '1.234 unidade(s)' in page.evaluate('s=>updateDiagnostic(s)',reason)
    assert 'O backup do PostgreSQL falhou' in page.evaluate("updateDiagnostic('PostgreSQL backup failed; no update was applied.')")


def test_full_admin_script_shows_update_while_other_settings_remain_pending(page):
    page.set_content('''<div class="topbar"></div><div id="view-settings"></div>
      <div id="settings-menu-options"></div><div id="settings-topic-modal" class="hidden"><div id="settings-topic-modal-content"></div></div>''')
    page.evaluate('''()=>{
      Object.defineProperty(window,'sessionStorage',{value:{getItem:()=>null,setItem:()=>{},removeItem:()=>{}}});
      window.raijinLocale=()=> 'pt-BR';window.calls=[];
      window.api=async(path,options={})=>{calls.push({path,options});
        if(path==='/api/auth/me')return {enabled:false,user:{id:1,role:'ADMIN'}};
        if(path==='/api/admin/updates')return {state:'CURRENT',pending:false,current_revision:'known-revision',database_schema_revision:126};
        if(path==='/api/admin/users')return [{id:2,username:'operador',enabled:true,role:'OPERATOR',mfa_enabled:false}];
        if(path==='/api/admin/auth-settings')return {password_history_count:1};
        if(path==='/api/settings')return {queue_timeline_wave_limit:10};
        if(path==='/api/admin/queue-timeline')return JSON.parse(options.body);
        if(path==='/api/admin/web-bind')return new Promise((resolve,reject)=>window.rejectNetwork=reject);
        if(path==='/api/admin/web-bind/addresses'){window.addressSignal=options.signal;return new Promise(()=>{})}
        if(path.startsWith('/api/admin/active-sessions'))return {items:[],total:0,has_more:false};
        if(path.includes('/security'))return {};
        return new Promise(()=>{});
      };
    }''')
    script(page,'console-panel-reads.js')
    script(page,'console-auth-ui.js')
    page.wait_for_function("document.querySelector('#console-update-status')?.textContent.includes('known-revision')")
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/users')")
    page.evaluate('''()=>{document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_function("document.querySelector('#console-users')?.textContent.includes('operador')")
    assert page.evaluate("calls.some(call=>call.path==='/api/admin/users')")
    assert not page.evaluate("calls.some(call=>call.path==='/api/admin/web-bind')")
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-general-section'));
      void raijinRefreshAdminSettings()}''')
    page.wait_for_function('typeof rejectNetwork === "function"')
    limit=page.locator('#console-queue-timeline input')
    page.wait_for_function("document.querySelector('#console-queue-timeline input').value==='10'")
    limit.fill('15')
    page.locator('#console-queue-timeline button').click()
    assert page.evaluate("JSON.parse(calls.find(c=>c.path==='/api/admin/queue-timeline').options.body)") == {'queue_timeline_wave_limit':15}
    assert page.evaluate("calls.some(call=>call.path==='/api/admin/web-bind')")
    assert page.locator('#console-update-apply').is_disabled()
    assert page.locator('#console-web-bind button').is_disabled()
    page.evaluate("rejectNetwork(Error('indisponível'))")
    page.wait_for_function("document.querySelector('#console-web-bind-status')?.textContent.includes('desabilitada')")
    assert page.evaluate('addressSignal.aborted')
    assert page.locator('#console-web-bind button').is_disabled()
    assert 'operador' in page.locator('#console-users').inner_text()
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      const previous=api;window.api=(path,options)=>path==='/api/admin/users'
      ?new Promise(resolve=>window.finishOldUsers=resolve):previous(path,options);void raijinRefreshAdminSettings()}''')
    page.wait_for_function('typeof finishOldUsers === "function"')
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.add('hidden')}''')
    page.wait_for_timeout(50)
    page.evaluate("finishOldUsers([{id:3,username:'tardio',enabled:true,role:'VIEWER'}])")
    page.wait_for_timeout(50)
    assert 'operador' in page.locator('#console-users').inner_text()
    assert 'tardio' not in page.locator('#console-users').inner_text()
    page.evaluate('''()=>{const previous=api;window.api=(path,options)=>{
        if(path==='/api/admin/web-bind')return new Promise(resolve=>window.finishOldBind=resolve);
        if(path==='/api/admin/web-bind/addresses')return Promise.resolve({addresses:[]});
        return previous(path,options)};
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_function('typeof finishOldBind === "function"')
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal').classList.add('hidden')}''')
    page.wait_for_timeout(50)
    page.evaluate("finishOldBind({host:'old-host',port:8080,transport:'http',locked:false,pending:false})")
    page.wait_for_timeout(50)
    assert page.locator('#console-web-bind button').is_disabled()
    assert page.locator('#console-web-bind select[name=host]').input_value() != 'old-host'
    page.evaluate('''()=>{const previous=api;window.api=(path,options)=>{
        if(path==='/api/admin/web-bind')return Promise.resolve({host:'127.0.0.1',port:8080,transport:'http',locked:false,pending:false});
        if(path==='/api/admin/web-bind/addresses')return Promise.resolve({addresses:[{value:'127.0.0.1',label:'Local'}]});
        return previous(path,options)};
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_function("document.querySelector('#console-web-bind select[name=host]')?.value==='127.0.0.1'")
    assert page.locator('#console-web-bind button').is_enabled()
    page.evaluate('''()=>{const previous=api;window.api=(path,options)=>{
        if(path==='/api/admin/web-bind')return new Promise(resolve=>window.finishRefreshBind=resolve);
        return previous(path,options)};void raijinRefreshAdminSettings()}''')
    page.wait_for_function('typeof finishRefreshBind === "function"')
    assert page.locator('#console-web-bind button').is_disabled()
    assert page.locator('#console-web-bind select[name=host]').input_value() == '127.0.0.1'
    page.evaluate("finishRefreshBind({host:'127.0.0.1',port:8080,transport:'http',locked:false,pending:false})")
    page.wait_for_function("!document.querySelector('#console-web-bind button').disabled")
    page.evaluate('''()=>{const previous=api;window.networkFlights=[];window.addressRequests=0;window.api=(path,options)=>{
        if(path==='/api/admin/web-bind')return new Promise(resolve=>networkFlights.push(resolve));
        if(path==='/api/admin/web-bind/addresses'){addressRequests++;return Promise.resolve({addresses:[]})}
        return previous(path,options)};
      void raijinRefreshAdminSettings();void raijinRefreshAdminSettings();void raijinRefreshAdminSettings()}''')
    page.wait_for_function('networkFlights.length===1 && addressRequests===1')
    assert page.locator('#console-web-bind button').is_disabled()
    page.evaluate("networkFlights[0]({host:'stale-host',port:8080,transport:'http',locked:false,pending:false})")
    page.wait_for_function('networkFlights.length===2 && addressRequests===2')
    assert page.locator('#console-web-bind button').is_disabled()
    assert page.locator('#console-web-bind select[name=host]').input_value() == '127.0.0.1'
    page.evaluate("networkFlights[1]({host:'127.0.0.1',port:8080,transport:'http',locked:false,pending:false})")
    page.wait_for_function("!document.querySelector('#console-web-bind button').disabled")
    assert page.evaluate('networkFlights.length===2 && addressRequests===2')
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      const previous=api;window.userFlights=[];window.api=(path,options)=>path==='/api/admin/users'
        ?new Promise(resolve=>userFlights.push(resolve)):previous(path,options);
      void raijinRefreshAdminSettings();void raijinRefreshAdminSettings();void raijinRefreshAdminSettings()}''')
    page.wait_for_function('userFlights.length===1')
    page.evaluate("userFlights[0]([{id:4,username:'primeira',enabled:true,role:'VIEWER'}])")
    page.wait_for_function("userFlights.length===2 && document.querySelector('#console-users').textContent.includes('primeira')")
    page.evaluate("userFlights[1]([{id:5,username:'atualizada',enabled:true,role:'VIEWER'}])")
    page.wait_for_function("document.querySelector('#console-users').textContent.includes('atualizada')")
    assert page.evaluate('userFlights.length')==2


def test_user_list_starts_without_waiting_for_network_settings(page):
    start=SOURCE.index('    const render = async () => {')
    end=SOURCE.index('      const bindForm =',start)
    prefix=ADMIN_CONTEXT+SOURCE[start:end]
    page.add_script_tag(content='''(()=>{
      const settingsTopicModal={classList:{contains:()=>false},contains:()=>true},query=()=>null;let sessionTab='active',updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{};
      const auditReader={load:()=>{}},authPolicyReader={load:()=>{}};
      const activeSessionReader={load:()=>{}},historySessionReader={load:()=>{}};
      const renderUpdateStatus=()=>{},renderUsers=users=>window.usersDisplayed=users.length;
      const apiCall=path=>path==='/api/admin/users'?Promise.resolve([{id:1}]):new Promise(()=>{});
    '''+prefix+'''return true;};window.testRender=render;})();''')
    page.evaluate('()=>{window.pendingRender=testRender()}')
    page.wait_for_function('window.usersDisplayed===1')


def test_user_list_retries_transient_failure_and_stops_after_close(page):
    page.set_content('''<div class="topbar"></div><div id="view-settings"></div>
      <div id="settings-menu-options"></div><div id="settings-topic-modal" class="hidden"><div id="settings-topic-modal-content"></div></div>''')
    page.evaluate('''()=>{
      Object.defineProperty(window,'sessionStorage',{value:{getItem:()=>null,setItem:()=>{},removeItem:()=>{}}});
      window.raijinLocale=()=> 'pt-BR';window.userAttempts=0;window.failUsers=true;
      const original=window.setTimeout;window.setTimeout=(fn,delay,...args)=>original(fn,delay>=5000&&delay<11000?40:delay,...args);
      window.api=async(path,options={})=>{
        if(path==='/api/auth/me')return {enabled:false,user:{id:1,role:'ADMIN'}};
        if(path==='/api/admin/updates')return {state:'CURRENT',pending:false};
        if(path==='/api/admin/users'){if(!options.managedRead)throw Error('admissão não solicitada');userAttempts++;
          if(userAttempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
          if(failUsers){const e=Error('temporário');e.status=503;throw e}
          return [{id:2,username:'recuperado',enabled:true,role:'OPERATOR',mfa_enabled:false}]}
        if(path.startsWith('/api/admin/active-sessions'))return {items:[],total:0,has_more:false};
        return {};
      };
    }''')
    script(page,'console-panel-reads.js')
    script(page,'console-auth-ui.js')
    page.evaluate('''()=>{document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_function('userAttempts>=2')
    page.evaluate('failUsers=false')
    page.wait_for_function("document.querySelector('#console-users').textContent.includes('recuperado')")
    page.evaluate('''()=>{failUsers=true;void raijinRefreshAdminSettings()}''')
    page.wait_for_function('userAttempts>=4')
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.add('hidden')}''')
    page.wait_for_timeout(100)
    attempts=page.evaluate('userAttempts')
    page.wait_for_timeout(150)
    assert page.evaluate('userAttempts') == attempts
    assert 'recuperado' in page.locator('#console-users').inner_text()


def test_user_list_waits_for_shared_read_slot(page):
    page.set_content('''<div class="topbar"></div><div id="view-settings"></div>
      <div id="settings-menu-options"></div><div id="settings-topic-modal" class="hidden"><div id="settings-topic-modal-content"></div></div>''')
    page.evaluate('''()=>{
      Object.defineProperty(window,'sessionStorage',{value:{getItem:()=>null,setItem:()=>{},removeItem:()=>{}}});
      window.raijinLocale=()=> 'pt-BR';window.userAttempts=0;window.releaseHeld=[];
      window.api=async(path,options={})=>{
        if(path.startsWith('/held'))return new Promise(resolve=>releaseHeld.push(resolve));
        if(path==='/api/auth/me')return {enabled:false,user:{id:1,role:'ADMIN'}};
        if(path==='/api/admin/updates')return {state:'CURRENT',pending:false};
        if(path==='/api/admin/users'){userAttempts++;return [{id:2,username:'operador',enabled:true,role:'OPERATOR',mfa_enabled:false}]}
        if(path.startsWith('/api/admin/active-sessions'))return {items:[],total:0,has_more:false};
        return {};
      };
    }''')
    script(page,'console-panel-reads.js')
    script(page,'console-auth-ui.js')
    page.wait_for_function("Boolean(document.querySelector('#console-users-section'))")
    page.evaluate('''()=>{window.heldController=new AbortController();
      RaijinPanelReads.fetchLong('/held/1',{signal:heldController.signal});
      RaijinPanelReads.fetchLong('/held/2',{signal:heldController.signal})}''')
    page.wait_for_function('releaseHeld.length===2')
    page.evaluate('''()=>{document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_timeout(150)
    assert page.evaluate('userAttempts') == 0
    page.evaluate('releaseHeld[0]({})')
    page.wait_for_function("document.querySelector('#console-users').textContent.includes('operador')")
    assert page.evaluate('userAttempts') == 1
    page.evaluate('releaseHeld[1]({})')


def test_network_settings_retry_only_failed_read(page):
    page.set_content('''<div class="topbar"></div><div id="view-settings"></div>
      <div id="settings-menu-options"></div><div id="settings-topic-modal" class="hidden"><div id="settings-topic-modal-content"></div></div>''')
    page.evaluate('''()=>{
      Object.defineProperty(window,'sessionStorage',{value:{getItem:()=>null,setItem:()=>{},removeItem:()=>{}}});
      window.raijinLocale=()=> 'pt-BR';window.bindAttempts=0;window.addressAttempts=0;window.failBind=false;
      const original=window.setTimeout;window.setTimeout=(fn,delay,...args)=>original(fn,delay>=5000&&delay<7000?40:delay,...args);
      window.api=async(path,options={})=>{
        if(path==='/api/auth/me')return {enabled:false,user:{id:1,role:'ADMIN'}};
        if(path==='/api/admin/updates')return {state:'CURRENT',pending:false};
        if(path==='/api/admin/web-bind'){if(!options.managedRead)throw Error('admissão não solicitada');bindAttempts++;
          if(bindAttempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
          if(bindAttempts===2||failBind){const e=Error('temporário');e.status=503;throw e}
          return {host:'127.0.0.1',port:8080,transport:'http',locked:false,pending:false}}
        if(path==='/api/admin/web-bind/addresses'){addressAttempts++;return {addresses:[{value:'127.0.0.1',label:'Local'}]}}
        return {};
      };
    }''')
    script(page,'console-panel-reads.js')
    script(page,'console-auth-ui.js')
    page.evaluate('''()=>{document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');void raijinRefreshAdminSettings()}''')
    page.wait_for_function("document.querySelector('#console-web-bind select[name=host]')?.value==='127.0.0.1'")
    assert page.evaluate('bindAttempts')==3
    assert page.evaluate('addressAttempts')==1
    assert page.locator('#console-web-bind button').is_enabled()
    # Hold the retry deadline until the driver has actually closed the modal.
    page.clock.install(time=1_700_000_000)
    page.clock.pause_at(1_700_000_001)
    page.evaluate('''()=>{failBind=true;void raijinRefreshAdminSettings()}''')
    page.wait_for_function('bindAttempts===4')
    assert page.locator('#console-web-bind button').is_disabled()
    page.evaluate('''()=>{document.querySelector('#view-settings').append(document.querySelector('#console-general-section'));
      document.querySelector('#settings-topic-modal').classList.add('hidden')}''')
    page.clock.run_for(8000)
    assert page.evaluate('bindAttempts')==4


def test_admin_pending_notices_keep_data_and_clear_after_completion(page):
    start=SOURCE.index('    function adminReadNotice(')
    end=SOURCE.index('    // Network changes',start)
    page.set_content('<section><div id="status">Dados anteriores</div></section>')
    page.evaluate('''()=>{window.timers=new Map();let id=0;window.setTimeout=(fn,ms)=>{timers.set(++id,{fn,ms});return id};
      window.clearTimeout=id=>timers.delete(id)}''')
    page.add_script_tag(content='''(()=>{const query=s=>document.querySelector(s),uiText=s=>s;
    '''+SOURCE[start:end]+'''window.notice=adminReadNotice('#status',()=>true)})();''')
    assert page.locator('[role=status]').count()==0
    page.evaluate("[...timers.values()].find(item=>item.ms===120000).fn()")
    assert 'demorando' in page.locator('[role=status]').inner_text()
    page.evaluate("[...timers.values()].find(item=>item.ms===300000).fn()")
    assert 'pendente' in page.locator('[role=status]').inner_text()
    assert page.locator('#status').inner_text()=='Dados anteriores'
    page.evaluate('notice()')
    assert page.locator('[role=status]').count()==0


def test_repeated_admin_refresh_keeps_original_wait_timer_until_latest_response(page):
    notice_start=SOURCE.index('    function adminReadNotice(')
    notice_end=SOURCE.index('    // Network changes',notice_start)
    start=SOURCE.index('    const render = async () => {')
    end=SOURCE.index('      const bindForm =',start)
    page.set_content('<section><div id="console-update-status">Atual</div><div id="console-users">Usuários</div></section>')
    page.evaluate('''()=>{window.timers=new Map();let id=0;window.setTimeout=(fn,ms)=>{timers.set(++id,{fn,ms});return id};
      window.clearTimeout=id=>timers.delete(id)}''')
    page.add_script_tag(content='''(()=>{
      const query=s=>document.querySelector(s),uiText=s=>s,settingsTopicModal={classList:{contains:()=>false},contains:()=>true};
      let sessionTab='active',updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;
      const auditReader={load:()=>{}},authPolicyReader={load:()=>{}},activeSessionReader={load:()=>{}},historySessionReader={load:()=>{}};
      const renderUpdateStatus=()=>{},renderUsers=()=>{};window.updateResolves=[];
      const apiCall=path=>path==='/api/admin/updates'?new Promise(resolve=>updateResolves.push(resolve)):new Promise(()=>{});
    '''+ADMIN_CONTEXT+SOURCE[notice_start:notice_end]+SOURCE[start:end]+'''return true;};window.testRender=render;})();''')
    page.evaluate('()=>{testRender();testRender()}')
    page.wait_for_function('updateResolves.length===1')
    assert page.evaluate('timers.size') == 6
    page.evaluate("updateResolves[0]({state:'OLD'})")
    page.wait_for_function('updateResolves.length===2')
    page.evaluate("[...timers.values()].filter(item=>item.ms===120000).forEach(item=>item.fn())")
    assert len(page.locator('[role=status]').all())==2
    page.evaluate("updateResolves[1]({state:'NEW'})")
    page.wait_for_function('timers.size===4')
    assert len(page.locator('[role=status]').all())==1


def test_update_refresh_coalesces_and_keeps_install_disabled_until_latest_result(page):
    start=SOURCE.index('    const render = async () => {')
    end=SOURCE.index('      const bindForm =',start)
    prefix=ADMIN_CONTEXT+SOURCE[start:end]
    page.add_script_tag(content='''(()=>{
      const apply={disabled:false},settingsTopicModal=null,query=s=>s==='#console-update-apply'?apply:null;window.apply=apply;let sessionTab='active',updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{};
      const auditReader={load:()=>{}},authPolicyReader={load:()=>{}};
      const activeSessionReader={load:()=>{}},historySessionReader={load:()=>{}};
      const renderUpdateStatus=state=>{window.receivedUpdate=state.state;apply.disabled=false};window.updateResolves=[];
      const renderUsers=()=>{};
      const apiCall=path=>path==='/api/admin/updates'?new Promise(resolve=>updateResolves.push(resolve)):new Promise(()=>{});
    '''+prefix+'''return true;};window.testRender=render;})();''')
    page.evaluate('()=>{testRender();testRender()}')
    page.wait_for_function('updateResolves.length===1')
    assert page.evaluate('apply.disabled')
    page.evaluate("updateResolves[0]({state:'OLD'})")
    page.wait_for_function("window.receivedUpdate==='OLD' && updateResolves.length===2")
    assert page.evaluate('apply.disabled')
    page.evaluate("updateResolves[1]({state:'NEW'})")
    page.wait_for_function("window.receivedUpdate==='NEW'")
    assert page.evaluate('receivedUpdate') == 'NEW'
    assert not page.evaluate('apply.disabled')


def test_settings_session_reads_only_start_in_open_users_topic_and_stop_on_close(page):
    start=SOURCE.index('    const settingsTopicModal=document.getElementById')
    middle=SOURCE.index('    const auditReader=',start)
    render_start=SOURCE.index('    const render = async () => {',middle)
    end=SOURCE.index('      const bindForm =',render_start)
    prefix=ADMIN_CONTEXT+SOURCE[start:middle]+'const auditReader={load:()=>{},reset:()=>{}},authPolicyReader={load:()=>{},reset:()=>{}};'+SOURCE[render_start:end]
    page.set_content('<div id="settings-topic-modal" class="hidden"><div id="settings-topic-modal-content"><section id="console-users-section"></section></div></div>')
    page.add_script_tag(content='''(()=>{
      window.events=[];const query=s=>document.querySelector(s),auditQuery=()=>'';let sessionTab='active';
      const activeSessionReader={load:()=>events.push('active'),reset:()=>events.push('reset-active')};
      const historySessionReader={load:()=>events.push('history'),reset:()=>events.push('reset-history')};
      let updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{},renderUpdateStatus=()=>{},renderUsers=()=>{};
      const apiCall=async()=>({});
    '''+prefix+'''return true;};window.testRender=render;})();''')
    page.evaluate('testRender()')
    assert page.evaluate('events') == []
    page.evaluate("() => {testRender();document.querySelector('#settings-topic-modal').classList.remove('hidden')}")
    page.wait_for_function("events.includes('active')")
    assert not page.evaluate("events.includes('history')")
    page.evaluate("document.querySelector('#settings-topic-modal').classList.add('hidden')")
    page.wait_for_function("events.includes('reset-active') && events.includes('reset-history')")
    page.evaluate("""() => {events.length=0;document.querySelector('#settings-topic-modal').classList.remove('hidden');
      document.querySelector('#settings-topic-modal-content').replaceChildren(document.createElement('section'))}""")
    page.wait_for_function("events.includes('reset-active') && events.includes('reset-history')")


def test_real_topic_navigation_cancels_inflight_session_reads(page):
    shell=Path('app/static/index.html').read_text()
    topic=shell[shell.index('let activeSettingsTopic=[];'):shell.index("document.addEventListener('click',event=>",shell.index('let activeSettingsTopic=[];'))]
    start=SOURCE.index('    const settingsTopicModal=document.getElementById')
    middle=SOURCE.index('    const auditReader=',start)
    render_start=SOURCE.index('    const render = async () => {',middle)
    end=SOURCE.index('      const bindForm =',render_start)
    prefix=ADMIN_CONTEXT+SOURCE[start:middle]+'const auditReader={load:()=>{},reset:()=>{}},authPolicyReader={load:()=>{},reset:()=>{}};'+SOURCE[render_start:end]
    page.set_content('''<div id="view-settings"><section id="console-users-section"><h2>Usuários</h2><div id="active"></div><div id="history"></div></section>
      <section id="console-general-section"><h2>Geral</h2></section></div>
      <div id="settings-topic-modal" class="hidden"><h2 id="settings-topic-modal-title"></h2><div id="settings-topic-modal-content"></div></div>''')
    page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.calls=[];window.raijinConsoleRole='ADMIN';
      window.api=(path,options)=>{if(path.startsWith('/api/admin/web-bind'))return Promise.resolve({addresses:[],host:'127.0.0.1',port:8080,transport:'http'});
        calls.push({path,signal:options.signal});return new Promise(()=>{})};
      window.raijinLocale=()=> 'pt-BR'}''')
    script(page,'console-panel-reads.js')
    page.add_script_tag(content='''(()=>{const query=s=>document.querySelector(s),auditQuery=()=>'';let sessionTab='active';
      const activeSessionReader=RaijinPanelReads.create({path:'/active',target:'#active',asyncPreparation:true,render:()=>{}});
      const historySessionReader=RaijinPanelReads.create({path:'/history',target:'#history',asyncPreparation:true,render:()=>{}});
      let updateReadEpoch=0,usersReadEpoch=0,networkReadEpoch=0,clearPendingUpdateNotice=null,clearPendingUsersNotice=null,clearPendingNetworkNotice=null;const adminReadNotice=()=>()=>{},renderUpdateStatus=()=>{},renderUsers=()=>{};
      const apiCall=async()=>({});
    '''+prefix+'''return true;};window.raijinRefreshAdminSettings=render;})();''')
    page.add_script_tag(content=topic)
    page.evaluate("openSettingsSection('console-users-section')")
    page.wait_for_function('calls.length===2')
    page.evaluate("openSettingsSection('console-general-section')")
    page.wait_for_function('calls.every(call=>call.signal.aborted)')
    assert sorted(page.evaluate('calls.map(call=>call.path)')) == ['/active', '/api/admin/users']
    page.evaluate("openSettingsSection('console-users-section')")
    page.wait_for_function('calls.length===4')
    assert page.evaluate('calls.slice(2).every(call=>!call.signal.aborted)') is True


def test_audit_reader_does_not_block_or_display_previous_filter(page):
    start=SOURCE.index('    const auditReader=')
    end=SOURCE.index('    const authPolicyReader=',start)
    page.set_content('<section><div id="console-auth-audit">Anterior</div></section>')
    page.evaluate('''()=>{window.filter='?actor=a';window.calls=[];window.raijinLocale=()=> 'pt-BR';
      window.api=(path,options)=>new Promise(resolve=>calls.push({path,signal:options.signal,resolve}))}''')
    script(page,'console-panel-reads.js')
    page.add_script_tag(content='''(()=>{const auditQuery=()=>window.filter,query=s=>document.querySelector(s);
      const uiText=s=>s,localTime=String,escapeHtml=s=>String(s);
    '''+SOURCE[start:end]+'''window.auditRead=()=>auditReader.load();})();''')
    page.evaluate('() => {window.oldRead=auditRead()}')
    page.wait_for_function('calls.length===1')
    page.evaluate("() => {filter='?actor=b';window.newRead=auditRead()}")
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].signal.aborted')
    page.evaluate("calls[1].resolve([{created_at:'now',actor:'Novo',event_type:'LOGIN',result:'OK'}]);newRead")
    page.evaluate("calls[0].resolve([{created_at:'old',actor:'Antigo',event_type:'LOGIN',result:'OK'}]);oldRead")
    assert 'Novo' in page.locator('#console-auth-audit').inner_text()
    assert 'Antigo' not in page.locator('#console-auth-audit').inner_text()


def test_auth_policy_reader_preserves_value_until_late_response(page):
    start=SOURCE.index('    const authPolicyReader=')
    end=SOURCE.index('    function adminReadNotice(',start)
    page.set_content('<section><form id="console-auth-policy"><input name="password_history_count" value="3"></form></section>')
    page.evaluate('''()=>{window.raijinLocale=()=> 'pt-BR';window.api=(path,options)=>{
      window.requestOptions=options;return new Promise(resolve=>window.finishPolicy=resolve)}}''')
    script(page,'console-panel-reads.js')
    page.add_script_tag(content='''(()=>{const query=s=>document.querySelector(s),uiText=s=>s;
    '''+SOURCE[start:end]+'''window.loadPolicy=()=>authPolicyReader.load();})();''')
    page.evaluate('()=>{window.policyRead=loadPolicy()}')
    page.wait_for_function('typeof finishPolicy === "function"')
    assert page.evaluate('requestOptions.readTimeoutMs') == 0
    assert page.locator('[name=password_history_count]').input_value() == '3'
    page.evaluate('finishPolicy({password_history_count:5});policyRead')
    assert page.locator('[name=password_history_count]').input_value() == '5'


def test_settings_history_page_reads_only_history_and_active_navigation_is_keyset(page):
    install(page,settings=True)
    assert page.evaluate('calls.map(call=>call.path)')==[
        '/api/admin/sessions?active_only=true&limit=5','/api/admin/sessions/history?page=1&page_size=5']
    page.locator('[data-session-tab="history"]').click()
    page.locator('[data-session-history-page="2"]').click()
    page.wait_for_function("calls.at(-1).path.includes('page=2')")
    assert page.evaluate('calls.length')==4
    assert page.locator('#console-session-history tbody tr').count()==1
    page.locator('[data-session-tab="active"]').click()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("calls.at(-1).path.includes('after=second')")
    assert page.evaluate('calls.length')==6
    assert not page.evaluate("calls.some(call=>/auth-audit|admin\\/users|updates|web-bind/.test(call.path))")


def test_switching_session_tabs_cancels_hidden_read_and_loads_visible_tab(page):
    install(page,settings=True)
    page.evaluate('''()=>{
      calls.length=0;window.api=(path,options)=>{calls.push({path,options});
        return new Promise(resolve=>{if(path.includes('/history'))window.finishHistory=resolve})};
      window.refreshing=reloadSessions();
    }''')
    page.wait_for_function('calls.length===2')
    page.locator('[data-session-tab="history"]').click()
    assert page.evaluate('calls[0].options.signal.aborted')
    assert page.evaluate('calls[1].options.signal.aborted') is False
    assert page.evaluate('calls.length')==2
    page.evaluate("finishHistory(answer('/api/admin/sessions/history?page=1'))")
    page.wait_for_function("document.querySelector('#console-session-history tbody tr')")


def test_settings_revoke_posts_to_authoritative_action_then_refreshes_only_session_pages(page):
    install(page,settings=True)
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('[data-session=\"5\"]'))")
    page.locator('[data-session="5"]').click()
    page.wait_for_function("calls.filter(call=>call.options.method==='POST').length===1")
    page.wait_for_function('calls.length===5')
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
