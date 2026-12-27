"""Exercise the same action templates used by compact and full source rows."""

from html.parser import HTMLParser
import json
from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


class WaveControls(HTMLParser):
    def __init__(self, markup):
        super().__init__()
        self.buttons = []
        self.links = []
        self.feed(markup)

    def handle_starttag(self, tag, attrs):
        if tag == "button":
            self.buttons.append(dict(attrs))
        elif tag == "a":
            self.links.append(dict(attrs))


def render_actions(status, **fields):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js is needed to execute source wave action templates")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    helper = page[page.index("function waveActionButtons("):page.index("function renderWaveHeads(")]
    wave = {"id": 64, "status": status, **fields}
    script = helper + "\nprocess.stdout.write(waveActionButtons(" + json.dumps(wave) + "));"
    result = subprocess.run([node, "-e", script], check=True, capture_output=True, text=True)
    return WaveControls(result.stdout)


def control_for(controls, action):
    return next(button for button in controls.buttons if action in button.get("class", "").split())


def test_compact_wave_has_primary_controls_and_all_non_cost_menu_actions():
    controls = render_actions("FAILED")
    # Cost is supplied by addWaveCostButtons, without an API call at render time.
    assert len(controls.buttons) == 6
    for action in ("wave-pause-action", "wave-resume-action", "wave-reprocess-action", "wave-report-action", "wave-remove-action"):
        assert control_for(controls, action)
    assert controls.links == [{"href": "/api/waves/64/manifest.csv"}]
    audit = next(button for button in controls.buttons if "secondary" == button.get("class"))
    assert "disabled" in audit
    assert control_for(controls, "wave-report-action")["onclick"] == "report(64)"


@pytest.mark.parametrize("status", ["COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"])
def test_audit_is_restored_only_for_eligible_states(status):
    controls = render_actions(status)
    audit = next(button for button in controls.buttons if button.get("onclick") == "verifyWave(64)")
    assert "disabled" not in audit
    assert "disabled" in control_for(controls, "wave-remove-action")


def test_superseded_keeps_readonly_actions_but_disables_mutations():
    controls = render_actions("SUPERSEDED")
    for action in ("wave-pause-action", "wave-resume-action", "wave-reprocess-action", "wave-remove-action"):
        button = control_for(controls, action)
        assert "disabled" in button
        assert "onclick" not in button
    assert "disabled" not in control_for(controls, "wave-report-action")
    assert controls.links


def test_deletion_uses_hint_when_present_and_server_validation_when_unknown():
    for status, fields, enabled in [
        ("PLANNED", {}, True),
        ("RESTORE_SCHEDULED", {}, True),
        ("RESTORING", {}, False),
        ("PAUSED", {"can_delete": False}, False),
        ("PLANNED", {"can_delete": False}, False),
        ("PAUSED", {"can_delete": True}, True),
    ]:
        button = control_for(render_actions(status, **fields), "wave-remove-action")
        assert ("disabled" not in button) == enabled
        if enabled:
            assert button["onclick"] == "deleteWave(64)"
            assert "servidor validará" in button["title"]


def test_cost_option_stays_visible_when_disabled_without_background_cost_queries():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js is needed to execute cost controls")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    helper = (page[page.index("const costTooltipResults="):page.index("function cancelCostTooltip(")]
              + page[page.index("function addWaveCostButtons()"):page.index("function renderSourceCost(")])
    prelude = r"""
const assert=require('node:assert/strict');
let costEstimationEnabled=false, button=null, queries=0;
const t=key=>require('./app/static/locales/pt-BR.json')[key];
const showWaveCost=()=>{};
const loadWaveCostTooltip=()=>{queries++};
const report={insertAdjacentElement:(_position,element)=>{button=element}};
const actions={querySelector:selector=>selector==='.wave-cost-action'?button:report};
const row={firstElementChild:{textContent:'#64: wave'},querySelector:()=>actions};
const document={querySelectorAll:()=>[row],createElement:()=>({dataset:{},setAttribute:()=>{}})};
"""
    checks = r"""
addWaveCostButtons();
assert.ok(button, 'Cost must remain available in the menu, not disappear');
assert.equal(button.disabled,true);
assert.ok(button.dataset.costHelp);
assert.match(button.dataset.waveDisabledReason,/desativada/);
button.onmouseenter();
button.onfocus();
assert.equal(queries,0);
const sameButton=button;
costEstimationEnabled=true;
addWaveCostButtons();
assert.equal(button,sameButton);
assert.equal(button.disabled,false);
assert.equal(button.dataset.waveDisabledReason,undefined);
assert.equal(queries,0, 'Re-enabling the setting must not calculate every wave');
button.onmouseenter();
assert.equal(queries,1);
"""
    subprocess.run([node, "-e", prelude + helper + checks], cwd=ROOT, check=True, text=True)


def test_status_tags_target_the_status_cell_in_both_table_layouts():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js is needed to execute status formatting")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    helper = page[page.index("function formatWaveStatuses()"):page.index("function updateWaveStatusHelp()")]
    prelude = r"""
const assert=require('node:assert/strict');
const Node={TEXT_NODE:3};
let rows=[];
const document={querySelectorAll:()=>rows};
"""
    checks = r"""
for(const compact of [true,false]){
  const status={childNodes:[{nodeType:3,textContent:'SUPERSEDED'}],querySelectorAll:()=>[],innerHTML:''};
  const restore={innerHTML:'BULK / 96h'};
  const cells=compact?[{},status,restore,{}]:[{},{},status,{},{},{},restore,{}];
  rows=[{querySelectorAll:()=>cells,querySelector:()=>compact?status:null}];
  formatWaveStatuses();
  assert.match(status.innerHTML,/status-superseded/);
  assert.equal(restore.innerHTML,'BULK / 96h');
}
"""
    subprocess.run([node, "-e", prelude + helper + checks], check=True, capture_output=True, text=True)
