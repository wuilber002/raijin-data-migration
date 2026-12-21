import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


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


def test_user_menu_keeps_original_disabled_controls(page):
    page.add_script_tag(path='app/static/action-menu.js')
    source = Path('app/static/console-auth-ui.js').read_text()
    render = source[source.index('      function renderUsers(users)'):source.index('      queryAll("[data-save-user]")')]
    page.evaluate("""() => {
      document.body.innerHTML='<div id="console-users"></div>';
      const identity={user:{id:1}},uiText=String,escapeHtml=String,query=$,queryAll=s=>document.querySelectorAll(s);
    """ + render + """}
      renderUsers([{id:1,username:'current',enabled:true,role:'ADMIN'}]);
    }""")
    page.locator('summary').click()
    buttons = page.locator('.console-user-actions button')
    assert buttons.all_text_contents() == ['Editar','Trocar senha','Salvar','Excluir']
    assert buttons.last.is_disabled()
