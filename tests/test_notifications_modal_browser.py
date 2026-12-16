"""Transient action feedback remains usable above nested application modals."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_notifications_above_nested_modals_and_clickable():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    notifications = html[html.index('function dismissNotification('):html.index('function sayProjectMoveComplete(')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width':1280, 'height':800})
        page.set_content('<!doctype html><html><head></head><body></body></html>')
        page.evaluate('''html=>{const doc=new DOMParser().parseFromString(html,'text/html');
          doc.querySelectorAll('style').forEach(style=>document.head.append(style.cloneNode(true)));
          document.body.innerHTML='<aside id="notification-stack" class="notification-stack"></aside>'+
            '<div class="modal" style="z-index:120"><div class="modal-panel">Primeiro</div></div>'+
            '<div class="modal" style="z-index:1250"><div class="modal-panel">Segundo</div></div>';
          document.body.classList.add('modal-open');window.$=s=>document.querySelector(s);
          window.escape=s=>String(s);window.showView=()=>{}}''', html)
        page.add_script_tag(content=notifications)
        page.evaluate("say('Falha na operação', true)")
        toast=page.locator('#notification-stack .notification')
        assert toast.is_visible()
        page.wait_for_function('''()=>{const e=document.querySelector('#notification-stack .notification'),b=e.getBoundingClientRect();
          return document.elementFromPoint(b.x+b.width/2,b.y+b.height/2)?.closest('.notification')===e}''')
        toast.locator('.notification-dismiss').click()
        assert toast.count()==0
        browser.close()
