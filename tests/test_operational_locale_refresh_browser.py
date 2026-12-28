"""Locale presentation must not trigger operational reads or clear failures."""

import os
from pathlib import Path

import pytest

from test_console_health_panels_browser import health
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)


@pytest.fixture
def operational(health):
    html = Path("app/static/index.html").read_text()
    health.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend',
        '<div id="view-dashboard"></div><div id="view-migrations"></div>');
      window.loadHealth=options=>RaijinHealthPanels.refresh(options);
      window.renderObservability=data=>$('#observability').innerHTML=
        '<button onclick="showObservabilityDetails(1)">'+(raijinLocale()==='en-US'?'Failed tasks':'Tarefas com falha')+': '+data.tasks.failed+'</button>';
    }""")
    start = html.index("function refreshLocalizedView()")
    health.add_script_tag(content=html[start:html.index("\n}", start) + 2] +
                          "\ndocument.addEventListener('raijin:language-changed',refreshLocalizedView);")
    return health


@pytest.mark.parametrize("view", ["dashboard", "queue"])
@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.parametrize("initial,target", [("pt-BR", "en-US"), ("en-US", "pt-BR")])
def test_ready_and_failed_panels_localize_without_reads_or_clearing_errors(operational, view, failed, initial, target):
    p = operational
    p.evaluate("""({view,initial})=>{
      window.locale=initial;window.raijinLocale=()=>locale;
      $('#view-queue').classList.toggle('active',view==='queue');
      $('#view-dashboard').classList.toggle('active',view==='dashboard');
    }""", {"view": view, "initial": initial})
    p.evaluate("loadHealth()")
    p.locator("#observability button").focus()
    if failed:
        p.evaluate("""()=>{
          window.api=async path=>{calls.push(path);throw new Error('offline')};
          return loadHealth();
        }""")
        assert p.locator("[data-panel-read-error]").count() == 3
    p.evaluate("calls=[]")
    p.evaluate("""target=>{
      locale=target;document.dispatchEvent(new Event('raijin:language-changed'));
    }""", target)
    assert p.evaluate("calls") == []
    assert p.locator("#observability button:focus").count() == 1
    assert p.locator("#observability button").inner_text() == (
        "Failed tasks: 0" if target == "en-US" else "Tarefas com falha: 0"
    )
    if view == "queue":
        assert p.locator("#activity .activity-title-label").first.inner_text() == (
            "VM CPU" if target == "en-US" else "CPU da VM"
        )
    else:
        assert p.get_by_role("group", name="raikou_sei_worker: " + (
            "Active" if target == "en-US" else "Ativo"
        )).count() == 1
    assert p.locator("[data-panel-read-error]").count() == (3 if failed else 0)
    if failed:
        assert p.locator("[data-alert-key=platform-unavailable]").count() == 1
        assert ("previous data retained" if target == "en-US" else "dados anteriores preservados") in p.locator(
            '[data-panel-read-error="#observability"]'
        ).inner_text()


@pytest.mark.parametrize("initial,target", [("pt-BR", "en-US"), ("en-US", "pt-BR")])
def test_locale_change_preserves_inflight_global_reads(operational, initial, target):
    p = operational
    p.evaluate("""initial=>{
      window.locale=initial;window.raijinLocale=()=>locale;
      window.finishes={};window.signals=[];
      window.api=(path,options)=>{calls.push(path);signals.push(options.signal);
        return new Promise(resolve=>finishes[path]=resolve)};
      window.pending=loadHealth();
    }""", initial)
    p.wait_for_function("Object.keys(finishes).length===3")
    p.evaluate("""target=>{
      locale=target;document.dispatchEvent(new Event('raijin:language-changed'));
      window.shared=RaijinHealthPanels.refreshCore();
    }""", target)
    assert p.evaluate("calls.length===3 && signals.every(signal=>!signal.aborted)") is True
    p.evaluate("""()=>{
      finishes['/api/operations'](ops);finishes['/api/platform/status'](host);
      finishes['/api/observability'](obs);
    }""")
    p.evaluate("Promise.all([pending,shared])")
    assert p.locator("#observability button").inner_text().endswith(": 0")
    assert p.locator("#activity .activity-title-label").first.inner_text() == (
        "VM CPU" if target == "en-US" else "CPU da VM"
    )
    assert p.evaluate("calls.length") == 3


def test_daily_feeds_reformat_retained_dates_without_refetching(operational):
    p = operational
    p.evaluate("""()=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.api=async path=>{calls.push(path);return path.startsWith('/api/tasks')
        ?[{id:1234,kind:'TRANSFER_CONTINUOUS',state:'READY'}]
        :[{created_at:'2026-12-28T10:11:12Z',kind:'DISCOVERY',message:'Salvar <private>'}]};
      return RaijinHealthPanels.refreshDaily();
    }""")
    assert p.evaluate("calls.length") == 2

    for language in ("en-US", "pt-BR"):
        p.evaluate("""language=>{
          locale=language;document.dispatchEvent(new Event('raijin:language-changed'));
        }""", language)
        assert p.locator("#daily-queue h3").inner_text() == ("Queue" if language == "en-US" else "Fila")
        assert p.locator("#daily-events h3").inner_text() == (
            "Recent activity" if language == "en-US" else "Últimas atividades"
        )
        assert p.evaluate("new Date('2026-12-28T10:11:12Z').toLocaleString(raijinLocale())") in p.locator(
            "#daily-events"
        ).inner_text()
        assert p.locator("#daily-events [data-daily-literal]").last.inner_text() == "Salvar <private>"
    assert p.evaluate("calls.length") == 2


def test_card_tooltip_keeps_keyboard_owner_when_mouse_crosses_repainted_card(operational):
    p = operational
    p.add_script_tag(content=Path("app/static/operational-shell.js").read_text())
    p.evaluate("""()=>{
      $('#health').innerHTML='<div class="metric"><span>First<span class="help" tabindex="0" data-help="First help">i</span></span><b>1</b></div>'+
        '<div class="metric"><span>Second<span class="help" tabindex="0" data-help="Second help">i</span></span><b>2</b></div>';
      OperationalShell.enhanceCards({root:$('#health'),observe:false});
    }""")
    controls = p.locator("#health .operational-card-info")
    controls.nth(1).focus()
    controls.nth(0).dispatch_event("mouseover")
    assert "Second help" in p.locator(".operational-card-tooltip").inner_text()
    controls.nth(1).evaluate("node=>node.dispatchEvent(new MouseEvent('mouseout',{bubbles:true,relatedTarget:document.body}))")
    assert p.locator(".operational-card-tooltip").is_visible()
    controls.nth(0).focus()
    assert "First help" in p.locator(".operational-card-tooltip").inner_text()


@pytest.mark.parametrize("target", ["en-US", "pt-BR"])
def test_lane_reader_keeps_pending_response_across_locale_change(operational, target):
    p = operational
    html = Path("app/static/index.html").read_text()
    p.evaluate("""initial=>{
      window.locale=initial;window.raijinLocale=()=>locale;
      $('#view-queue').insertAdjacentHTML('beforeend','<div id="transfer-queue"></div>');
      window.api=(path,options)=>{calls.push(path);window.signal=options.signal;
        return new Promise(resolve=>window.finish=resolve)};
      window.renderTransferQueue=value=>$('#transfer-queue').textContent=raijinLocale()+': '+value.total;
      window.addRestoreAvailabilityIndicators=()=>{};
      window.loadFlightBoardAvailability=async()=>{};
    }""", "pt-BR" if target == "en-US" else "en-US")
    start = html.index("const transferQueuePanelReader=")
    p.add_script_tag(content=html[start:html.index("async function loadCoreHealth(options)", start)])
    p.evaluate("()=>{window.pending=loadTransferQueuePanel()}")
    p.wait_for_function("typeof finish==='function'")
    p.evaluate("""target=>{
      locale=target;document.dispatchEvent(new Event('raijin:language-changed'));
      window.shared=loadTransferQueuePanel();
    }""", target)
    assert p.evaluate("calls.length===1&&!signal.aborted") is True
    p.evaluate("finish({total:1234});Promise.all([pending,shared])")
    assert p.locator("#transfer-queue").inner_text() == target + ": 1234"
    assert p.evaluate("calls") == ["/api/transfer-queue"]


def test_daily_feed_pending_reads_survive_language_change(operational):
    p = operational
    p.evaluate("""()=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;window.finishes={};window.signals=[];
      window.api=(path,options)=>{calls.push(path);signals.push(options.signal);
        return new Promise(resolve=>finishes[path]=resolve)};
      window.pending=RaijinHealthPanels.refreshDaily();
    }""")
    p.wait_for_function("Object.keys(finishes).length===2")
    p.evaluate("""()=>{
      locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'));
      window.shared=RaijinHealthPanels.refreshDaily();
    }""")
    assert p.evaluate("calls.length===2&&signals.every(signal=>!signal.aborted)") is True
    p.evaluate("""()=>{
      finishes['/api/tasks?limit=8']([]);finishes['/api/events?limit=8']([]);
    }""")
    p.evaluate("Promise.all([pending,shared])")
    assert p.locator("#daily-queue h3").inner_text() == "Queue"
    assert p.locator("#daily-events h3").inner_text() == "Recent activity"
    assert p.evaluate("calls.length") == 2
