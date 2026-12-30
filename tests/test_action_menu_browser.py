import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_menu_update_retains_controls_focus_and_disabled_state(page):
    page.add_style_tag(path='app/static/action-menu.css')
    page.add_script_tag(path='app/static/action-menu.js')
    page.evaluate("""()=>{
      const control=(name,disabled=false)=>{
        const button=document.createElement('button');button.textContent=name;button.disabled=disabled;
        button.onclick=()=>calls.push(name);return button;
      };
      window.retainedControls={queue:control('Adicionar à fila',true),report:control('Relatório'),remove:control('Excluir')};
      window.retainedMenu=RaijinActionMenu.create([
        {name:'Excluir',control:retainedControls.remove},{name:'Relatório',control:retainedControls.report},
        {name:'Adicionar à fila',control:retainedControls.queue}
      ],'Mais ações');
      document.body.append(retainedMenu);
    }""")
    page.locator("summary").click()
    page.evaluate("retainedControls.report.focus()")
    page.evaluate("""()=>{
      retainedControls.queue.textContent='Add to queue';retainedControls.report.textContent='Report';retainedControls.remove.textContent='Delete';
      RaijinActionMenu.update(retainedMenu,[
        {name:'Delete',control:retainedControls.remove},{name:'Report',control:retainedControls.report},
        {name:'Add to queue',control:retainedControls.queue}
      ],'More actions');
    }""")
    assert page.evaluate("document.activeElement===retainedControls.report&&retainedMenu.open") is True
    assert page.locator("summary").get_attribute("aria-label") == "More actions"
    assert page.locator('[role="group"]').get_attribute("aria-label") == "More actions"
    assert page.locator(".raijin-actions-panel button").all_text_contents() == ["Add to queue", "Report", "Delete"]
    assert page.locator(".raijin-actions-panel button").first.is_disabled()
    assert page.evaluate("calls") == []
    page.get_by_role("button", name="Report", exact=True).click()
    assert page.evaluate("calls") == ["Relatório"]
    assert page.evaluate("retainedMenu.open") is False


def test_action_menu_order_mouse_keyboard_and_viewport(page):
    page.set_viewport_size(dict(width=340, height=460))
    page.add_style_tag(path='app/static/action-menu.css')
    page.add_script_tag(path='app/static/action-menu.js')
    page.evaluate("""() => {
      document.body.style.cssText='position:fixed;bottom:0;right:0';
      const items=['Excluir','Salvar','Editar','Adicionar à fila','Desativar','Ativar','Log'].map(
        (name,i)=>({name,position:[1,4,2,10,5,1][i],disabled:name==='Log',action:()=>calls.push(name)}));
      document.body.append(RaijinActionMenu.create(items),RaijinActionMenu.create(items));
    }""")
    first = page.locator('.raijin-actions').first
    trigger = first.locator('summary')
    trigger.click()
    buttons = first.locator('button')
    assert buttons.all_text_contents() == ['Ativar','Adicionar à fila','Editar','Salvar','Log','Excluir','Desativar']
    # Native details fires toggle asynchronously; place() sets both coordinates.
    page.wait_for_function("""() => {
        const panel = document.querySelector('.raijin-actions[open] .raijin-actions-panel');
        return panel && panel.style.top && panel.style.left;
    }""", timeout=3000)
    box = first.locator('.raijin-actions-panel').bounding_box()
    assert box['x'] >= 0 and box['y'] >= 0 and box['y']+box['height'] <= 460
    for i, color in [(2,'rgb(48, 68, 99)'),(5,'rgb(171, 48, 57)'),(6,'rgb(171, 48, 57)')]:
        buttons.nth(i).hover()
        assert buttons.nth(i).evaluate('b=>getComputedStyle(b).backgroundColor') == color
    buttons.nth(2).click()
    assert page.evaluate('calls') == ['Editar']
    assert not first.evaluate('m=>m.open')
    trigger.press('ArrowUp')
    page.keyboard.press('ArrowUp')
    page.keyboard.press('ArrowUp')
    assert page.evaluate('document.activeElement.textContent') == 'Salvar'
    page.keyboard.press('Escape')
    assert trigger.evaluate('b=>b===document.activeElement')
    trigger.click()
    page.locator('summary').last.click()
    assert page.locator('details[open]').count() == 1
    page.mouse.click(10,10)
    assert not page.locator('details[open]').count()


@pytest.mark.parametrize('width,side', [(1100,'right'), (1100,'left'), (340,'right')])
def test_menu_help_stays_visible_and_clear_of_actions(page, width, side):
    page.set_viewport_size(dict(width=width, height=520))
    for asset in ('action-menu','button-tooltips'):
        page.add_style_tag(path=f'app/static/{asset}.css')
        page.add_script_tag(path=f'app/static/{asset}.js')
    page.evaluate("""side => {
      const control=document.createElement('button');
      control.innerHTML='Auditoria profunda <span class="help" data-help="Confere os objetos no destino.">i</span>';
      const menu=RaijinActionMenu.create([{name:'Auditoria profunda',control},{name:'Excluir',action:()=>{}}]);
      menu.style.cssText='position:fixed;top:60px;'+side+':18px';
      document.body.append(menu);
    }""", side)
    page.locator('summary').click()
    page.locator('.help').hover()
    tip = page.locator('#raijin-button-tooltip')
    tip.wait_for()
    assert 'Confere os objetos' in tip.inner_text()
    assert tip.evaluate("""t=>{
        const panel=document.querySelector('.raijin-actions-panel');
        const a=t.getBoundingClientRect(), b=panel.getBoundingClientRect();
        return +getComputedStyle(t).zIndex > +getComputedStyle(panel).zIndex &&
          a.left>=0 && a.right<=innerWidth && a.top>=0 && a.bottom<=innerHeight &&
          (a.right<=b.left || a.left>=b.right || a.top>=b.bottom || a.bottom<=b.top)
    }""")
    page.mouse.move(2, 2)
    page.locator('.raijin-actions-panel button').first.focus()
    tip.wait_for()
    page.keyboard.press('Escape')
    tip.wait_for(state='hidden')


def test_user_menu_protects_internal_admin_and_save_tracks_pending_changes(page):
    page.add_script_tag(path='app/static/action-menu.js')
    source = Path('app/static/console-auth-ui.js').read_text()
    helpers = source[source.index('  const accountErrors ='):source.index('  const roleRank =')]
    render = source[source.index('      function renderUsers(users)'):source.index('      queryAll("[data-reset-user-password]")')]
    page.evaluate("""() => {
      document.body.innerHTML='<div id="console-users"></div>';
      const localTime = value => value || '—';
      const identity={user:{id:1}},uiText=String,escapeHtml=String,query=$,queryAll=s=>document.querySelectorAll(s);
      const sessionTab='active',activeSessionReader={load(){}};
      const apiCall=async (path,options)=>{
        const payload=JSON.parse(options.body);
        calls.push({path,payload});
        if (window.failSave) throw Error('Save failed');
        return {role:'OPERATOR',enabled:true,...payload};
      };
      window.say=(message,error)=>{window.saveError={message,error}};
    """ + helpers + render + """}
      renderUsers([{id:1,username:'current',enabled:true,role:'ADMIN'},
                   {id:2,username:'admin',enabled:true,role:'ADMIN',is_internal_admin:true},
                   {id:3,username:'operator',enabled:true,role:'OPERATOR'}]);
    }""")
    for user_id, deletable in [(1, False), (2, False), (3, True)]:
        row = page.locator(f'[data-user="{user_id}"]')
        row.locator('summary').click()
        buttons = row.locator('.console-user-actions button')
        assert buttons.all_text_contents() == ['Editar','Trocar senha','Excluir']
        assert buttons.last.is_enabled() == deletable
        row.locator('summary').click()
    row = page.locator('[data-user="3"]')
    role = row.locator('select')
    enabled = row.locator('input')
    save = row.locator('[data-save-user]')
    assert row.locator('td:nth-last-child(2) [data-save-user]').count() == 1
    assert save.is_disabled()
    role.select_option('VIEWER')
    assert save.is_enabled()
    role.select_option('OPERATOR')
    assert save.is_disabled()
    enabled.uncheck()
    assert save.is_enabled()
    save.click()
    assert save.is_disabled()
    assert page.evaluate('calls') == [{'path': '/api/admin/users/3', 'payload': {'enabled': False}}]
    enabled.check()
    assert save.is_enabled()
    role.select_option('VIEWER')
    page.evaluate('window.failSave=true')
    save.click()
    assert save.is_enabled()
    assert role.input_value() == 'VIEWER'
    assert page.evaluate('saveError') == {'message': 'account.failed', 'error': True}
    page.evaluate('window.failSave=false')
    save.click()
    assert save.is_disabled()
    assert page.evaluate('calls.at(-1).payload') == {'role': 'VIEWER', 'enabled': True}
