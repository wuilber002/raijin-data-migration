"""Discovery focus, cancellation affordance and history stay scoped/stable."""

import os

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.fixture
def discovery(page):
    page.evaluate("""() => {
      $('#test-panel').id='discovery-queue';window.focusedDiscoveryJobId=64;window.discoveryQueueRows=[];
      window.escape=value=>String(value??'').replaceAll('<','&lt;').replaceAll('"','&quot;');
      window.duration=value=>`${value}s`;window.discoveryModeLabel=value=>value;
      window.discoveryCheckpoint=value=>`${value.checkpoint_pages_completed} páginas`;
      window.discoveryMessages=value=>`<details class="discovery-messages"><summary>Mensagens</summary>${value.error}</details>`;
      window.rows=[{id:64,source_name:'Source one',source_id:3,mode:'REMOTE',state:'RUNNING',
        checkpoint_pages_completed:2,elapsed_seconds:10,attempts:1,error:'Retorno persistido'}];
      window.scrolls=0;HTMLElement.prototype.scrollIntoView=function(){scrolls+=1};
      window.api=async path=>{calls.push(path);return rows};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "console-discovery-panel.js")
    return page


def test_discovery_renders_all_fields_and_noop_preserves_focus_expansion_and_one_scroll(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.wait_for_function("scrolls===1")
    assert discovery.locator("th").all_inner_texts() == ["Última execução", "Origem", "Método", "Estado atual", "Checkpoint", "Tempo ativo", "Tentativas", "Mensagens", "Ação"]
    assert discovery.locator("[data-cancel-discovery-job='64']").count() == 1
    discovery.evaluate("$('#discovery-queue details').open=true;$('#discovery-queue summary').focus();$('#discovery-job-64').dataset.keep='yes';raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("#discovery-job-64[data-keep=yes]").count() == 1
    discovery.evaluate("rows=[{...rows[0],elapsed_seconds:11}];raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("#discovery-queue details").evaluate("node=>node.open")
    assert discovery.locator("#discovery-queue summary:focus").count() == 1
    assert discovery.evaluate("scrolls") == 1


def test_same_focus_shares_request_and_changed_focus_aborts_and_rejects_old_result(discovery):
    discovery.evaluate("""() => {
      window.finishes=[];window.signals=[];window.api=(path,options)=>new Promise(resolve=>{calls.push(path);finishes.push(resolve);signals.push(options.signal)});
      window.first=raijinRefreshDiscoveryQueuePanel();window.second=raijinRefreshDiscoveryQueuePanel();
    }""")
    assert discovery.evaluate("first===second && calls.length===1")
    discovery.evaluate("() => {focusedDiscoveryJobId=65;window.next=raijinRefreshDiscoveryQueuePanel()}")
    assert discovery.evaluate("signals[0].aborted")
    discovery.evaluate("finishes[1]([{...rows[0],id:65,source_name:'Source two'}]);next")
    discovery.evaluate("finishes[0](rows);first")
    assert discovery.locator("#discovery-job-65").count() == 1
    assert discovery.locator("#discovery-job-64").count() == 0
    assert discovery.evaluate("discoveryQueueRows[0].id") == 65


def test_failed_refresh_preserves_old_rows_and_uses_one_notice_and_retry_budget(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("api=async path=>{calls.push(path);throw Error('timeout')};raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel({background:true})")
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel({background:true})")
    assert discovery.evaluate("calls.length") == 2
    assert discovery.locator("#discovery-job-64").count() == 1
    assert discovery.locator("[data-panel-read-error]").count() == 1
    discovery.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert discovery.locator("#discovery-job-64").count() == 1
    assert discovery.locator("[data-panel-read-error]").count() == 1


def test_removed_action_never_moves_keyboard_focus_to_a_different_jobs_cancel_button(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("$('#discovery-queue [data-cancel-discovery-job]').focus();rows=[{...rows[0],id:66}];raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("[data-cancel-discovery-job='66']").count() == 1
    assert discovery.locator("[data-cancel-discovery-job='66']:focus").count() == 0
