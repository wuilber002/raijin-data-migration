"""Wave menu labels localize in place while retaining controls and cost reads."""

import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)
KINDS = ("pause", "resume", "reprocess", "cost", "report", "copyRetry", "manifest", "audit", "remove")


@pytest.fixture
def menus(shell):
    p = shell
    html = Path("app/static/index.html").read_text()
    for name in ("action-menu.css", "button-tooltips.css"):
        p.add_style_tag(content=Path("app/static", name).read_text())
    p.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      for(const node of document.querySelectorAll('.view'))node.classList.remove('active');
      $('#view-migrations').classList.add('active');
      $('#view-migrations').innerHTML='<section class="card"><h2>Ondas</h2><button id="waves-queue-all">Queue all</button>'+
        '<input id="wave-menu-draft" value="Salvar &lt;draft&gt;">'+
        '<div id="waves" style="overflow:auto;max-height:400px"></div></section>';
      window.selectedSource='17';window.raijinSelectedProjectId='2';
      window.sources=[{id:17,deactivated:false}];window.waveRenderedRows=[];
      window.costEstimationEnabled=true;window.calls=[];window.actions=[];
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.report=id=>actions.push(['report',id]);window.waveAction=(...args)=>actions.push(args);
      window.deleteWave=id=>actions.push(['delete',id]);window.verifyWave=id=>actions.push(['audit',id]);
      window.openCopyRetry=id=>actions.push(['copyRetry',id]);window.showWaveCost=id=>actions.push(['cost',id]);
    }""")
    for prefix in ("const fmt =", "function money("):
        p.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    p.add_script_tag(content=Path("app/static/console-panel-reads.js").read_text())
    start = html.index("function costTooltip(data){")
    p.add_script_tag(content=html[start:html.index("function renderSourceCost(", start)])
    p.add_script_tag(content=Path("app/static/action-menu.js").read_text())
    p.add_script_tag(content=Path("app/static/button-tooltips.js").read_text())
    start = html.index("function waveActionButtons(")
    p.add_script_tag(content=html[start:html.index("function renderWaveHeads(", start)])
    start = html.index("  window.raijinWavePosition=panel=>")
    p.add_script_tag(content=html[start:html.index("  const loadWavesWithNormalizedActions", start)])
    start = html.index("  document.addEventListener('raijin:language-changed',normalizeWaveActions);")
    p.add_script_tag(content=html[start:html.index("\n  /*", start)])
    p.evaluate("""()=>{
      window.mountWave=(status='PLANNED',crown=false)=>{
        const head=(crown?'👑 ':'')+'#71: ';
        $('#waves').innerHTML='<table><tbody><tr data-wave-status="'+status+'"><td>'+head+
          '<span data-wave-literal></span></td><td class="wave-status-cell">'+status+'</td><td></td></tr></tbody></table>';
        const row=$('#waves tr'),name=row.querySelector('[data-wave-literal]');
        name.textContent='Salvar <Wave> #333';raijinExplicitLocale(name);
        row.lastElementChild.innerHTML=waveActionButtons({id:71,status,can_delete:status==='PLANNED'});
        if(status==='PLANNED')row.lastElementChild.insertAdjacentHTML('afterbegin',
          '<button class="queue-action" onclick="queuePlannedWave(71)">Adicionar à fila</button>');
        waveRenderedRows=[{id:71,status}];
        $('#waves-queue-all').dataset.readyScope=JSON.stringify(['2','17']);
        addWaveCostButtons();normalizeWaveActions();
        window.originalButtons=new Map([...$('#waves').querySelectorAll('button[data-wave-menu-action]')].map(button=>[button.dataset.waveMenuAction,button]));
        window.originalMenu=$('#waves details');
      };
    }""")
    return p


@pytest.mark.parametrize("status", ["PLANNED", "COMPLETED", "SUPERSEDED", "TRANSFER_DRAINING"])
@pytest.mark.parametrize("initial,target", [("pt", "en"), ("en", "pt")])
def test_menu_localizes_without_replacing_buttons_or_changing_permissions(menus, status, initial, target):
    p = menus
    p.evaluate("setLanguage", initial)
    p.evaluate("status=>mountWave(status,true)", status)
    p.locator("#waves summary").click()
    p.locator('#waves [data-wave-menu-action="report"]').focus()
    snapshot = p.evaluate("Object.fromEntries([...originalButtons].map(([kind,button])=>[kind,button.disabled]))")
    for language in (target, initial, target):
        p.evaluate("setLanguage", language)
        assert p.locator("#waves details").evaluate("node=>node===originalMenu&&node.open") is True
        assert p.locator('#waves [data-wave-menu-action="report"]:focus').count() == 1
        assert p.evaluate("[...originalButtons].every(([kind,button])=>button===document.querySelector('#waves [data-wave-menu-action='+kind+']'))") is True
        assert p.evaluate("Object.fromEntries([...originalButtons].map(([kind,button])=>[kind,button.disabled]))") == snapshot
        for kind in KINDS + (("queue",) if status == "PLANNED" else ()):
            button = p.locator('#waves [data-wave-menu-action="' + kind + '"]')
            assert button.get_attribute("aria-label") == p.evaluate("key=>waveMenuCopy(key)", kind)
            assert button.get_attribute("data-tooltip-title") == p.evaluate("key=>waveMenuCopy(key)", kind)
        assert p.locator("#waves summary").get_attribute("aria-label") == p.evaluate("waveMenuCopy('more')")
        assert p.locator("#waves [role=group]").get_attribute("aria-label") == p.evaluate("waveMenuCopy('more')")
        assert p.locator('#waves [title]:not([title=""])').count() == 0
        assert p.locator("#waves .integrity-help").get_attribute("aria-hidden") == "true"
        assert p.locator("#waves .integrity-help").get_attribute("data-help") is None
        assert p.locator("#waves [data-wave-literal]").inner_text() == "Salvar <Wave> #333"
        assert p.locator("#wave-menu-draft").input_value() == "Salvar <draft>"
        assert p.locator("#waves .wave-actions-cell > button").evaluate_all(
            "buttons=>buttons.map(button=>button.dataset.waveMenuAction)"
        ) == ["pause", "resume", "reprocess"]
        order = p.locator("#waves .wave-more-panel > button").evaluate_all(
            "buttons=>buttons.map(button=>button.dataset.waveMenuAction)"
        )
        assert order[-1] == "remove"
        if status == "PLANNED":
            assert order[0] == "queue"
        if status == "SUPERSEDED":
            assert all(snapshot[kind] for kind in ("pause", "resume", "reprocess", "audit", "copyRetry", "remove"))
            assert not any(snapshot[kind] for kind in ("report", "manifest", "cost"))
    assert p.evaluate("calls.length===0&&actions.length===0") is True


@pytest.mark.parametrize("kind,key", [("audit", "audit"), ("remove", "remove"), ("cost", "cost")])
def test_disabled_controls_show_localized_standard_popup(menus, kind, key):
    p = menus
    p.evaluate("mountWave('TRANSFER_DRAINING')")
    if kind == "cost":
        p.evaluate("costEstimationEnabled=false;addWaveCostButtons();normalizeWaveActions()")
    p.locator("#waves summary").click()
    button = p.locator('#waves [data-wave-menu-action="' + kind + '"]')
    assert button.is_disabled()
    button.hover()
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert button.get_attribute("data-tooltip-description") == p.evaluate("key=>waveMenuCopy('disabled.'+key)", key)
        assert p.evaluate("key=>waveMenuCopy('disabled.'+key)", key) in p.locator("#raijin-button-tooltip").inner_text()
    assert p.evaluate("calls.length===0&&actions.length===0") is True


def test_unknown_disabled_reason_remains_literal_in_both_languages(menus):
    p = menus
    p.evaluate("""()=>{
      mountWave();const button=$('#waves .wave-reprocess-action');
      button.disabled=true;button.dataset.waveDisabledReason='Salvar <Request-64>';
      normalizeWaveActions();
    }""")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        button = p.locator("#waves .wave-reprocess-action")
        assert button.get_attribute("data-tooltip-description") == p.evaluate(
            "waveMenuCopy('disabled.detail',{details:'Salvar <Request-64>'})"
        )
    assert p.evaluate("calls.length") == 0


def test_pending_cost_read_and_open_popup_survive_locale_change(menus):
    p = menus
    p.evaluate("mountWave('COMPLETED')")
    p.locator("#waves summary").click()
    cost = p.locator("#waves .wave-cost-action")
    cost.focus()
    p.wait_for_function("calls.length===1")
    p.evaluate("setLanguage('en')")
    assert p.evaluate("calls.length===1&&!calls[0].options.signal.aborted") is True
    assert cost.evaluate("node=>document.activeElement===node") is True
    assert p.locator("#raijin-button-tooltip").is_visible()
    assert p.evaluate("t('migrationCost.tooltipWaiting')") in p.locator("#raijin-button-tooltip").inner_text()
    p.evaluate("""()=>{
      calls[0].resolve({summary_available:true,currency:'USD',totals:{one_time:12.5,recurring_monthly:1.5},
        total_completeness:{one_time:true},missing_rates:[]});
    }""")
    p.wait_for_function("document.querySelector('#waves .wave-cost-action').dataset.costLoaded==='true'")
    for language in ("pt", "en"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("costTooltipResults.has(document.querySelector('#waves .wave-cost-action'))") is True
        expected = p.evaluate("costTooltip(costTooltipResults.get(document.querySelector('#waves .wave-cost-action')).data)")
        assert p.locator("#raijin-button-tooltip .raijin-button-tooltip-body").inner_text() == expected
        assert cost.evaluate("node=>document.activeElement===node") is True
    assert p.evaluate("calls.length===1&&actions.length===0") is True


@pytest.mark.parametrize("state,key", [
    ("loading", "plannedLoading"), ("paged", "plannedPaged"), ("empty", "plannedEmpty"),
    ("missing", "sourceRequired"), ("inactive", "sourceReadOnly"), ("count", "plannedCount"),
    ("unknownRows", "plannedLoading"),
])
def test_queue_all_header_relocalizes_from_cached_state_without_unlocking(menus, state, key):
    p = menus
    p.evaluate("""state=>{
      mountWave();const button=$('#waves-queue-all');button.disabled=true;
      if(state==='loading')delete button.dataset.readyScope;
      if(state==='paged')$('#waves').dataset.paged='true';
      if(state==='empty')waveRenderedRows=[];
      if(state==='missing')selectedSource='';
      if(state==='inactive')sources[0].deactivated=true;
      if(state==='count')waveRenderedRows=Array.from({length:1234},()=>({status:'PLANNED'}));
      if(state==='unknownRows')waveRenderedRows=null;
    }""", state)
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        button = p.locator("#waves-queue-all")
        assert button.is_disabled()
        assert button.inner_text() == p.evaluate("waveMenuCopy('queueAll')")
        assert button.get_attribute("data-tooltip-description") == p.evaluate(
            "key=>waveMenuCopy(key,{count:fmt(1234)})", key
        )
        assert button.get_attribute("title") in (None, "")
    assert p.evaluate("calls.length===0&&actions.length===0") is True


def test_menu_keyboard_navigation_and_open_summary_help_follow_locale(menus):
    p = menus
    p.evaluate("setLanguage('en')")
    p.evaluate("mountWave()")
    summary = p.locator("#waves summary")
    summary.focus()
    for language in ("pt", "en"):
        p.evaluate("setLanguage", language)
        assert summary.evaluate("node=>document.activeElement===node") is True
        p.wait_for_function("document.querySelector('#raijin-context-tooltip').textContent.includes(waveMenuCopy('more'))")
    p.keyboard.press("ArrowDown")
    assert p.locator('#waves [data-wave-menu-action="queue"]:focus').count() == 1
    p.evaluate("setLanguage('pt')")
    assert p.locator("#waves details").evaluate("node=>node.open") is True
    p.keyboard.press("End")
    assert p.locator('#waves [data-wave-menu-action="remove"]:focus').count() == 1
    p.keyboard.press("Escape")
    assert p.locator("#waves details").evaluate("node=>!node.open") is True
    assert summary.evaluate("node=>document.activeElement===node") is True
    assert p.evaluate("calls.length===0&&actions.length===0") is True


def test_closing_menu_still_cancels_pending_cost_read(menus):
    p = menus
    p.evaluate("mountWave('COMPLETED')")
    p.locator("#waves summary").click()
    p.locator("#waves .wave-cost-action").focus()
    p.wait_for_function("calls.length===1")
    p.keyboard.press("Escape")
    assert p.evaluate("calls[0].options.signal.aborted") is True
    p.evaluate("calls[0].resolve({summary_available:true,currency:'USD',totals:{one_time:99}})")
    p.wait_for_function("!costTooltipFlights.has(document.querySelector('#waves .wave-cost-action'))")
    assert p.evaluate("!costTooltipResults.has(document.querySelector('#waves .wave-cost-action'))") is True
    assert p.evaluate("calls.length===1&&actions.length===0") is True


def test_failed_cost_read_stays_localized_without_automatic_retry(menus):
    p = menus
    p.evaluate("mountWave('COMPLETED')")
    p.locator("#waves summary").click()
    p.locator("#waves .wave-cost-action").focus()
    p.wait_for_function("calls.length===1")
    p.evaluate("calls[0].reject(new Error('offline'))")
    p.wait_for_function("costTooltipResults.has(document.querySelector('#waves .wave-cost-action'))")
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        assert p.evaluate("t('migrationCost.tooltipError',{details:t('migrationCost.read.unknown')})") in p.locator(
            "#raijin-button-tooltip"
        ).inner_text()
        assert p.locator("#waves .wave-cost-action:focus").count() == 1
    assert p.evaluate("calls.length===1&&actions.length===0") is True


def test_reenabling_cost_uses_current_hint_not_old_disabled_reason(menus):
    p = menus
    p.evaluate("costEstimationEnabled=false;mountWave('COMPLETED')")
    cost = p.locator("#waves .wave-cost-action")
    assert cost.is_disabled()
    p.evaluate("setLanguage('en')")
    assert cost.get_attribute("data-tooltip-description") == p.evaluate("waveMenuCopy('disabled.cost')")
    p.evaluate("costEstimationEnabled=true;addWaveCostButtons();normalizeWaveActions()")
    assert cost.is_enabled()
    assert cost.get_attribute("data-wave-disabled-key") is None
    assert cost.get_attribute("data-tooltip-description") == p.evaluate("t('migrationCost.tooltipIdle')")
    assert p.evaluate("calls.length===0&&actions.length===0") is True


def test_crowned_wave_keeps_open_menu_and_focus_after_row_replacement(menus):
    p = menus
    p.evaluate("mountWave('PLANNED',true)")
    p.locator("#waves summary").click()
    p.locator("#waves .wave-report-action").focus()
    p.evaluate("""()=>{
      const restore=raijinWavePosition($('#waves'));
      mountWave('PLANNED',true);restore();
    }""")
    assert p.locator("#waves details").evaluate("node=>node.open") is True
    assert p.locator("#waves .wave-report-action:focus").count() == 1
    assert p.evaluate("calls.length===0&&actions.length===0") is True


@pytest.mark.parametrize("width", [390, 1440])
def test_localized_menu_stays_in_viewport(menus, width):
    p = menus
    p.set_viewport_size({"width": width, "height": 900})
    p.evaluate("mountWave('PLANNED')")
    p.locator("#waves summary").click()
    for language in ("en", "pt"):
        p.evaluate("setLanguage", language)
        box = p.locator("#waves .wave-more-panel").bounding_box()
        assert box and box["x"] >= 0 and box["x"] + box["width"] <= width + 1
        assert box["y"] >= 0 and box["y"] + box["height"] <= 901
    assert p.evaluate("calls.length===0&&actions.length===0") is True


def test_late_catalog_readiness_relabels_existing_controls_without_reading(menus):
    p = menus
    p.evaluate("""()=>{
      window.actualMenuT=t;window.t=key=>key;
      window.raijinI18nReady=new Promise(resolve=>window.finishMenuLabels=resolve);
      mountWave('PLANNED');
    }""")
    html = Path("app/static/index.html").read_text()
    p.add_script_tag(content=next(
        line for line in html.splitlines() if line.strip().startswith("window.raijinI18nReady?.then(normalizeWaveActions")
    ))
    p.locator("#waves summary").click()
    p.locator("#waves .wave-report-action").focus()
    assert p.locator("#waves .wave-pause-action").get_attribute("aria-label") == "Pause"
    p.evaluate("t=actualMenuT;finishMenuLabels()")
    p.wait_for_function("document.querySelector('#waves .wave-pause-action').getAttribute('aria-label')==='Pausar'")
    assert p.locator("#waves .wave-report-action:focus").count() == 1
    assert p.locator("#waves details").evaluate("node=>node===originalMenu&&node.open") is True
    assert p.evaluate("calls.length===0&&actions.length===0") is True
