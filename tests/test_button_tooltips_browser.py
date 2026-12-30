"""Shared button tooltip: real production CSS/JS, no API/cloud calls."""
import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def page():
    pw = pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page(viewport={'width': 1440, 'height': 900})
        page.route('**/*', lambda route: route.abort())
        shell = (ROOT / 'app/static/index.html').read_text()
        styles = '\n'.join(re.findall(r'<style[^>]*>(.*?)</style>', shell, re.S))
        page.set_content('''<style>''' + styles + '''</style><section class="card" id="source-summary">
          <h2>Fontes e inventário</h2><div id="source-summary-actions" class="source-summary-actions">
          <button id="objects" class="source-objects-action source-icon-action" title="Objetos desta source" aria-label="Objetos desta source">📄</button>
          <button id="cost" class="cost-action source-cost-action source-icon-action" title="Custo estimado desta source" aria-label="Custo estimado desta source" data-cost-help="Clique para consultar os custos.">💰</button>
          <button id="drain" class="source-transfer-drain-action source-icon-action" title="Parar e drenar transfers — Bloqueia novas admissões." aria-label="■ Parar e drenar transfers" data-drain-help="Bloqueia novas admissões. Restores AWS não são cancelados.">■</button>
          <button id="audit" class="source-deep-audit-action source-icon-action" title="Auditoria das waves concluídas" aria-label="Auditoria profunda da source">🛡</button>
          <button id="source-completion-action" title="Resultado final ainda indisponível: a source não foi concluída">🏁 Resultado final</button>
          <button id="wave-configure-open">Configurar onda</button></div></section>
          <button id="nested" aria-label="Validar destino OCI">Validar destino OCI <span class="help" tabindex="0" data-help="Verifica a configuração do destino.">i</span></button>
          <button id="disabled" disabled title="Corrija a configuração antes de continuar.">Executar</button>
          <span id="existing-description">Outro texto acessível</span>
          <div class="help" id="field-help" tabindex="0" data-help="Ajuda independente do campo.">i</div>''')
        page.evaluate('''() => {
          window.raijinLocale=()=>window.locale||'pt-BR';window.calls=[];
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
          for (const button of document.querySelectorAll('button')) button.onclick=()=>calls.push(button.id);
        }''')
        # Keep the original rich field/status help engine in the test, to
        # prove a nested help icon no longer produces a second tooltip.
        generic = next(line for line in shell.splitlines() if line.startswith("(()=>{const tooltip=document.createElement('div');tooltip.className='raijin-tooltip hidden'"))
        page.add_script_tag(content=generic)
        page.add_style_tag(content=(ROOT/'app/static/button-tooltips.css').read_text())
        page.add_script_tag(content=(ROOT/'app/static/button-tooltips.js').read_text())
        page.clock.install()
        yield page
        browser.close()


@pytest.mark.parametrize('identity,title', [('objects','Objetos'), ('cost','Custo'),
    ('drain','Parar e drenar transfers'), ('audit','Deep Audit'),
    ('source-completion-action','Resultado final'), ('wave-configure-open','Configurar onda')])
def test_source_buttons_have_one_named_explanatory_tooltip_without_native_or_css_duplicate(page, identity, title):
    page.locator('#'+identity).hover()
    page.clock.fast_forward(5000)
    tooltip = page.locator('#raijin-button-tooltip')
    assert tooltip.is_visible()
    assert tooltip.locator('strong').inner_text() == title
    assert tooltip.locator('.raijin-button-tooltip-body').inner_text().strip()
    assert page.locator('#'+identity).get_attribute('title') == ''
    assert page.locator('#'+identity).evaluate("el=>getComputedStyle(el,'::after').content") == 'none'
    assert page.locator('[role="tooltip"]:visible').count() == 1
    assert page.evaluate('calls') == []
    assert tooltip.evaluate('el=>getComputedStyle(el).backgroundColor') == ('rgb(69, 10, 10)' if identity=='drain' else 'rgb(13, 21, 36)')


def test_help_added_after_keyboard_focus_is_visible_without_stealing_focus_or_reviving_escape(page):
    page.evaluate("""()=>{
      const button=document.createElement('button');button.id='late-help';button.textContent='Download';
      button.onclick=()=>calls.push('late-help');document.body.append(button);button.focus();
    }""")
    assert not page.locator('#raijin-button-tooltip').is_visible()
    page.evaluate("RaijinButtonTooltips.set(document.querySelector('#late-help'),{title:'Download',description:'New report help.'})")
    page.clock.fast_forward(5000)
    assert page.locator('#raijin-button-tooltip').is_visible()
    assert page.locator('.raijin-button-tooltip-body').inner_text()=='New report help.'
    assert page.locator('#late-help').evaluate('node=>node===document.activeElement')
    page.keyboard.press('Escape')
    page.evaluate("RaijinButtonTooltips.set(document.querySelector('#late-help'),{title:'Download',description:'Updated report help.'})")
    assert not page.locator('#raijin-button-tooltip').is_visible()
    page.locator('#objects').focus();page.locator('#late-help').focus()
    page.clock.fast_forward(5000)
    assert page.locator('.raijin-button-tooltip-body').inner_text()=='Updated report help.'
    assert page.evaluate('calls')==[]


def test_metadata_for_focused_button_does_not_steal_another_hovered_popup(page):
    # Separate the targets so the first popup cannot physically cover the hover target.
    page.locator('#disabled').evaluate("node=>node.style.cssText='position:fixed;right:24px;top:24px'")
    page.locator('#objects').focus();page.locator('#disabled').hover()
    page.clock.fast_forward(5000)
    assert page.locator('.raijin-button-tooltip-body').inner_text()=='Corrija a configuração antes de continuar.'
    page.evaluate("RaijinButtonTooltips.set(document.querySelector('#objects'),{title:'Objects',description:'Updated focused-button help.'})")
    assert page.locator('.raijin-button-tooltip-body').inner_text()=='Corrija a configuração antes de continuar.'
    assert page.locator('#objects').evaluate('node=>node===document.activeElement')
    page.locator('#cost').focus();page.locator('#objects').focus()
    page.clock.fast_forward(5000)
    assert page.locator('.raijin-button-tooltip-body').inner_text()=='Updated focused-button help.'
    assert page.evaluate('calls')==[]


def test_field_popup_and_button_popup_keep_one_owner_during_metadata_changes(page):
    page.locator('#field-help').evaluate("node=>node.style.cssText='position:fixed;right:24px;top:24px'")
    page.locator('#objects').focus();page.locator('#field-help').hover()
    assert page.locator('[role="tooltip"]:visible').count()==1
    assert page.locator('#raijin-context-tooltip').is_visible()
    page.evaluate("RaijinButtonTooltips.set(document.querySelector('#objects'),{title:'Objects',description:'Updated focused-button help.'})")
    assert page.locator('[role="tooltip"]:visible').count()==1
    assert page.locator('#raijin-context-tooltip').is_visible()
    page.locator('#cost').focus()
    page.clock.fast_forward(5000)
    assert page.locator('[role="tooltip"]:visible').count()==1
    assert page.locator('#raijin-button-tooltip').is_visible()
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    assert not page.locator('#raijin-context-tooltip').is_visible()
    page.locator('#field-help').focus()
    assert page.locator('[role="tooltip"]:visible').count()==1
    assert page.locator('#raijin-context-tooltip').is_visible()
    assert page.evaluate('calls')==[]


def test_focus_escape_aria_and_click_handlers_are_preserved(page):
    button = page.locator('#objects')
    button.evaluate("el=>el.setAttribute('aria-describedby','existing-description')")
    button.focus()
    page.clock.fast_forward(5000)
    assert page.locator('#raijin-button-tooltip').is_visible()
    assert button.get_attribute('aria-describedby').split() == ['existing-description','raijin-button-tooltip']
    page.keyboard.press('Escape')
    assert not page.locator('#raijin-button-tooltip').is_visible()
    assert button.get_attribute('aria-describedby') == 'existing-description'
    page.keyboard.press('Enter')
    assert page.evaluate('calls') == ['objects']


def test_dynamic_cost_and_resume_text_refresh_without_native_popup_or_observer_loop(page):
    page.locator('#cost').hover()
    page.clock.fast_forward(5000)
    page.evaluate("document.querySelector('#cost').dataset.costHelp='Armazenamento OCI/mês: 42 USD.'")
    page.wait_for_function("document.querySelector('.raijin-button-tooltip-body').textContent.includes('42 USD')")
    page.locator('#drain').hover()
    page.clock.fast_forward(5000)
    page.evaluate('''() => {
      const button=document.querySelector('#drain');button.title='Novo aviso nativo';
      button.setAttribute('aria-label','▶ Retomar transferências globais');
      button.dataset.drainHelp='A fila global está bloqueada. Clique para retomar.';
    }''')
    page.wait_for_function("document.querySelector('.raijin-button-tooltip-title').textContent==='Retomar transferências globais'")
    assert page.locator('#drain').get_attribute('title') == ''
    assert page.locator('#raijin-button-tooltip').evaluate("el=>el.classList.contains('is-danger')")
    page.evaluate("document.querySelector('#drain').remove()")
    page.wait_for_function("document.querySelector('#raijin-button-tooltip').hidden")


def test_nested_help_and_disabled_reasons_use_only_one_raijin_layer(page):
    page.locator('#nested .help').hover()
    page.clock.fast_forward(5000)
    assert page.locator('[role="tooltip"]:visible').count() == 1
    assert page.locator('.raijin-button-tooltip-title').inner_text() == 'Validar destino OCI'
    page.locator('#disabled').hover(force=True)
    page.clock.fast_forward(5000)
    assert page.locator('.raijin-button-tooltip-body').inner_text() == 'Corrija a configuração antes de continuar.'
    page.locator('#field-help').hover()
    assert page.locator('[role="tooltip"]:visible').count() == 1
    assert page.locator('.raijin-tooltip').is_visible()


def test_reusable_api_is_plain_text_localized_and_keeps_popup_inside_mobile_viewport(page, tmp_path):
    page.evaluate('''() => {
      const button=document.createElement('button');button.id='new';button.textContent='Nova ação';
      document.body.append(button);
      window.RaijinButtonTooltips.set(button,{title:'Nova ação',description:'<img src=x onerror=alert(1)> Explicação',tone:'default'});
    }''')
    page.set_viewport_size({'width':390,'height':844})
    page.locator('#new').focus()
    page.clock.fast_forward(5000)
    assert page.locator('#raijin-button-tooltip img').count() == 0
    assert '<img' in page.locator('.raijin-button-tooltip-body').inner_text()
    box = page.locator('#raijin-button-tooltip').bounding_box()
    assert box['x'] >= 0 and box['x'] + box['width'] <= 390
    page.screenshot(path=str(tmp_path/'button-tooltip-mobile.png'),full_page=True)
    page.evaluate("window.locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    page.locator('#objects').focus()
    page.clock.fast_forward(5000)
    assert page.locator('.raijin-button-tooltip-title').inner_text() == 'Objects'


def test_delay_cancels_on_escape_or_target_change(page):
    tip=page.locator('#raijin-button-tooltip')
    page.locator('#objects').hover()
    page.clock.fast_forward(4000)
    assert not tip.is_visible()
    page.locator('#cost').hover()
    page.clock.fast_forward(2000)
    assert not tip.is_visible()
    page.keyboard.press('Escape')
    page.clock.fast_forward(5000)
    assert not tip.is_visible()
