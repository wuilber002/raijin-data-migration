"""Shared card help stays localized without replacing controls or reading APIs."""

import json
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)
HELP_KEY = (
    "Quantidade de sources cadastradas neste projeto. Cada source representa um bucket AWS "
    "e seu destino OCI configurado."
)


@pytest.fixture
def cards(shell):
    p = shell
    reads = []
    p.on("request", lambda request: reads.append(request.url) if "/api/" in request.url else None)
    p.add_style_tag(content=Path("app/static/operational-shell.css").read_text())
    p.add_style_tag(content=Path("app/static/button-tooltips.css").read_text())
    p.evaluate("""()=>{
      const host=document.createElement('section');host.id='card-locale-test';
      host.style.cssText='position:fixed;top:100px;left:20px;width:min(420px,calc(100vw - 40px));z-index:500;background:#0f172a';
      host.innerHTML='<h2>Fixture</h2><p id="existing-card-description">Existing description</p><div tabindex="0" id="card-blur">Outside</div>';
      document.body.prepend(host);
      document.addEventListener('raijin:language-changed',()=>{
        for(const label of host.querySelectorAll('[data-fixture-title]')){
          label.textContent=t('Consoles ativas');raijinExplicitLocale(label);
        }
      });
    }""")
    p.add_script_tag(content=Path("app/static/operational-shell.js").read_text())
    p.add_script_tag(content=Path("app/static/button-tooltips.js").read_text())
    yield p
    assert reads == []


def mount_card(p, kind, help_key=None):
    p.evaluate("""({kind,helpKey})=>{
      const host=document.querySelector('#card-locale-test'),title=t('Consoles ativas');
      const help=helpKey?t(helpKey):'';
      let card;
      if(kind==='factory'){
        card=OperationalShell.createCard({title,value:'1234',help,kind:'status'});
        card.querySelector('.operational-card-title > span').dataset.fixtureTitle='';
      }else{
        card=document.createElement('div');card.className='metric';card.dataset.cardKind='status';
        card.innerHTML='<span class="with-help"><span data-fixture-title></span></span><b>1234</b>';
        card.querySelector('[data-fixture-title]').textContent=title;
        if(kind==='span'){
          const info=document.createElement('span');info.className='help';info.tabIndex=0;
          info.textContent='i';if(help)info.dataset.help=help;card.firstChild.append(info);
        }else if(help)card.dataset.cardHelp=help;
      }
      host.append(card);window.fixtureCard=card;
      raijinExplicitLocale(card.querySelector('[data-fixture-title]'));
      OperationalShell.enhanceCards({root:host,observe:false});
      window.fixtureControl=card.querySelector('.operational-card-info');
      fixtureControl.setAttribute('aria-describedby','existing-card-description');
    }""", {"kind": kind, "helpKey": help_key})


@pytest.mark.parametrize("kind", ["span", "button", "factory"])
@pytest.mark.parametrize("custom", [False, True])
@pytest.mark.parametrize("initial,target", [("pt", "en"), ("en", "pt")])
def test_card_popup_and_accessible_names_switch_live(cards, kind, custom, initial, target):
    p = cards
    p.evaluate("setLanguage", initial)
    mount_card(p, kind, HELP_KEY if custom else None)
    control = p.locator("#card-locale-test .operational-card-info")
    control.focus()
    popup_id = "operational-card-tooltip" if kind == "span" else "raijin-button-tooltip"
    popup = p.locator("#" + popup_id)
    for language in (target, initial, target):
        p.evaluate("setLanguage", language)
        title = p.evaluate("t('Consoles ativas')")
        assert control.get_attribute("aria-label") == p.evaluate(
            "title=>t('operationalCard.about',{title})", title
        )
        assert p.locator("#card-locale-test .operational-card").get_attribute("aria-label") == title + ": 1234"
        expected = p.evaluate("t", HELP_KEY) if custom else p.evaluate(
            "title=>t('operationalCard.currentValue',{title})", title
        )
        assert expected in popup.inner_text()
        assert popup.is_visible()
        assert p.evaluate("document.activeElement===fixtureControl&&fixtureControl.isConnected") is True
        assert p.evaluate("fixtureCard.querySelector('b').textContent") == "1234"
        assert set(control.get_attribute("aria-describedby").split()) == {"existing-card-description", popup_id}
        assert p.locator('#card-locale-test [title]:not([title=""])').count() == 0
        if kind != "span":
            assert p.locator("#operational-card-tooltip").is_hidden()
    p.locator("#card-blur").focus()
    assert control.get_attribute("aria-describedby") == "existing-card-description"
    assert popup.is_hidden()
    control.hover()
    assert popup.is_visible()
    p.evaluate("setLanguage", initial)
    assert p.evaluate("title=>t('operationalCard.about',{title})", p.evaluate("t('Consoles ativas')")) == control.get_attribute("aria-label")


def test_unknown_help_and_literal_title_are_never_treated_as_markup(cards):
    p = cards
    mount_card(p, "span")
    p.evaluate("""()=>{
      const label=fixtureCard.querySelector('[data-fixture-title]');
      label.removeAttribute('data-fixture-title');label.textContent='Salvar <Project "A">';
      raijinExplicitLocale(label);
      fixtureCard.dataset.cardHelp='AWS <Request-64> "Salvar"';
      OperationalShell.enhanceCards({root:document.querySelector('#card-locale-test'),observe:false});
    }""")
    p.locator("#card-locale-test .operational-card-info").focus()
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.locator("#operational-card-tooltip .operational-card-tooltip-body").inner_text() == 'AWS <Request-64> "Salvar"'
        assert p.locator("#card-locale-test .operational-card-info").get_attribute("aria-label") == p.evaluate(
            "t('operationalCard.about',{title:'Salvar <Project \"A\">'})"
        )
        assert p.locator("#operational-card-tooltip script").count() == 0


@pytest.mark.parametrize("width", [320, 1440])
def test_empty_title_uses_localized_information_and_popup_fits_viewport(cards, width):
    p = cards
    p.set_viewport_size({"width": width, "height": 800})
    mount_card(p, "span")
    p.evaluate("""()=>{
      fixtureCard.querySelector('[data-fixture-title]').remove();
      OperationalShell.enhanceCards({root:document.querySelector('#card-locale-test'),observe:false});
    }""")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        p.locator("#card-locale-test .operational-card-info").focus()
        title = p.evaluate("t('operationalCard.information')")
        assert p.locator("#card-locale-test .operational-card-info").get_attribute("aria-label") == p.evaluate(
            "title=>t('operationalCard.about',{title})", title
        )
        box = p.locator("#operational-card-tooltip").bounding_box()
        assert box and box["x"] >= 0 and box["x"] + box["width"] <= width + 1


@pytest.mark.parametrize("ready", [True, False])
def test_card_created_before_catalog_readiness_updates_open_popup(browser, ready):
    p = browser.new_page()
    errors = []
    p.on("pageerror", lambda error: errors.append(str(error)))
    try:
        p.set_content("<main><h2>Fixture</h2></main>")
        p.add_style_tag(content=Path("app/static/operational-shell.css").read_text())
        p.evaluate("""()=>{
          window.raijinI18nReady=new Promise((resolve,reject)=>{window.finishCatalog=resolve;window.rejectCatalog=reject});
          window.reads=[];window.api=path=>reads.push(path);
        }""")
        p.add_script_tag(content=Path("app/static/operational-shell.js").read_text())
        p.evaluate("""()=>{
          window.card=OperationalShell.createCard({title:'Consoles ativas',value:'1234'});
          document.querySelector('main').append(card);
          OperationalShell.enhanceCards({root:document.querySelector('main'),observe:false});
        }""")
        p.locator(".operational-card-info").focus()
        assert p.locator(".operational-card-info").get_attribute("aria-label") == "About Consoles ativas"
        if not ready:
            p.evaluate("rejectCatalog(new Error('catalog unavailable'));raijinI18nReady.catch(()=>{})")
            p.evaluate("new Promise(resolve=>requestAnimationFrame(resolve))")
            assert p.locator(".operational-card-info").get_attribute("aria-label") == "About Consoles ativas"
            assert "Shows the current value of Consoles ativas." in p.locator("#operational-card-tooltip").inner_text()
            assert p.evaluate("reads") == [] and not errors
            return
        catalog = json.loads(Path("app/static/locales/pt-BR.json").read_text())
        p.evaluate(r"""catalog=>{
          window.t=(key,values={})=>(catalog[key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
          finishCatalog();
        }""", catalog)
        p.wait_for_function("document.querySelector('.operational-card-info').getAttribute('aria-label')==='Sobre Consoles ativas'")
        assert "Mostra o valor atual de Consoles ativas." in p.locator("#operational-card-tooltip").inner_text()
        assert p.evaluate("reads") == []
        assert not errors
    finally:
        p.close()


@pytest.mark.parametrize("initial,target", [("en", "pt"), ("pt", "en")])
def test_field_help_uses_current_catalog_and_accessible_description(browser, initial, target):
    p = browser.new_page()
    errors, reads = [], []
    p.on("pageerror", lambda error: errors.append(str(error)))
    p.on("request", lambda request: reads.append(request.url) if "/api/" in request.url else None)
    try:
        p.route("**/*", lambda route: route.fulfill(
            body='<main><h2>Fixture</h2><p id="existing">Existing description</p><label><span class="help" tabindex="0" aria-describedby="existing">i</span></label><button>Outside</button></main>',
            content_type="text/html"))
        p.goto("https://component.test/")
        catalogs = {
            locale: {"translation": json.loads(Path(f"app/static/locales/{locale}.json").read_text())}
            for locale in ("en-US", "pt-BR")
        }
        p.evaluate("""catalogs=>{
          const node=document.createElement('script');node.id='login-locales';node.type='application/json';
          node.textContent=JSON.stringify(catalogs);document.body.append(node);
        }""", catalogs)
        for name in ("vendor/i18next-26.0.0.min.js", "i18n.js"):
            p.add_script_tag(content=Path("app/static", name).read_text())
        p.evaluate("raijinI18nReady")
        p.evaluate("setLanguage", initial)
        p.add_style_tag(content=Path("app/static/operational-shell.css").read_text())
        p.add_script_tag(content=Path("app/static/operational-shell.js").read_text())
        p.evaluate("""key=>{
          document.querySelector('.help').dataset.help=t(key);
          OperationalShell.enableHelpTooltips();
        }""", HELP_KEY)
        p.locator(".help").focus()
        for language in (target, initial):
            p.evaluate("setLanguage", language)
            assert p.evaluate("t", HELP_KEY) in " ".join(p.locator("#operational-help-tooltip").inner_text().split())
            assert p.evaluate("t('operationalCard.information')") in p.locator(
                ".operational-help-tooltip-title"
            ).inner_text()
            assert set(p.locator(".help").get_attribute("aria-describedby").split()) == {
                "existing", "operational-help-tooltip"
            }
        p.locator("button").focus()
        assert p.locator("#operational-help-tooltip").is_hidden()
        assert p.locator(".help").get_attribute("aria-describedby") == "existing"
        assert not errors and not reads
    finally:
        p.close()
