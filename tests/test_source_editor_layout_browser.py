"""Source editor layout must not change its existing operational rules."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_source_editor_header_and_creation_reset():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    functions = html[html.index('window.raijinSourceEditorLayout='):html.index('async function loadAwsConnections(')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div id="source-modal"><div class="modal-header"><h2>Editar</h2>
          <button class="modal-close">Fechar</button></div><form id="source-form">
          <label><span>Região AWS</span><input id="region"></label>
          <div class="source-form-actions"><button id="source-submit">Salvar</button></div>
          </form></div>''')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {window.$=s=>document.querySelector(s);window.editingSource=1;
          window.sources=[{id:1,aws_region:'us-east-1',aws_region_alignment:{ready:false}}];
          window.submits=0;document.querySelector('#source-form').onsubmit=e=>{e.preventDefault();submits++};}''')
        page.add_script_tag(content=functions)
        page.evaluate('raijinSourceEditorLayout(true);applyAwsConnectionRegion(sources[0])')
        assert page.locator('.modal-header button').all_text_contents() == ['Revalidar região', 'Salvar', 'Fechar']
        assert page.locator('#source-region-info').inner_text() == 'Desconhecida'
        assert page.locator('label > span .raijin-status-led[data-state="error"]').count() == 1
        page.locator('#source-submit').click()
        assert page.evaluate('submits') == 1
        page.evaluate('raijinSourceEditorLayout(false);editingSource="";applyAwsConnectionRegion()')
        assert page.locator('.modal-header button').all_text_contents() == ['Fechar']
        assert page.locator('.source-form-actions #source-submit').count() == 1
        assert page.locator('.source-region-label-led').count() == 0
        browser.close()
