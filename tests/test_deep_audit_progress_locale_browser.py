"""Exercise audit progress with the real locale runtime and retained snapshots."""

import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)


@pytest.fixture
def progress(shell):
    page = shell
    html = Path("app/static/index.html").read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-queue').classList.add('active');
      window.calls=[];window.api=async path=>{calls.push(path);return data};
      window.data={queue_paused:false,audits:[{
        task_id:1,wave_id:2,task_state:'READY',project_name:'Salvar',
        wave_name:'Refresh <private>',objects_checked:1234,objects_total:5678,
        bytes_checked:2048,bytes_total:4096,rate_mbps:0,failed:0,
        started_at:'2026-12-27T15:00:00Z',completed_at:'2026-12-28T15:00:00Z',
        elapsed_seconds:86400
      }]};
    }""")
    page.add_script_tag(content=Path("app/static/duration-format.js").read_text())
    for prefix in ("const fmt =", "const bytes =", "const duration ="):
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    page.add_script_tag(content=Path("app/static/console-panel-reads.js").read_text())
    start = html.index("function renderDeepAudits(data)")
    page.add_script_tag(content=html[start:html.index("\nconst observabilityTitles=", start)])
    return page


@pytest.mark.parametrize("state", ["READY", "RUNNING", "PAUSED", "SUCCEEDED", "FAILED", "CANCELLED"])
@pytest.mark.parametrize("initial,target", [("pt", "en"), ("en", "pt")])
def test_progress_localizes_state_metrics_and_dates_without_rereading(progress, state, initial, target):
    page = progress
    page.evaluate("setLanguage", initial)
    page.evaluate("state=>data.audits[0].task_state=state", state)
    assert page.evaluate("loadDeepAuditPanel()") is True
    if state != "RUNNING":
        page.locator("#deep-audits summary").click()
        page.locator("#deep-audits summary").focus()
    for language in (target, initial):
        page.evaluate("setLanguage", language)
        heading = page.locator("#deep-audits h3" if state == "RUNNING" else "#deep-audits summary")
        assert page.evaluate("t", "deepAuditProgress.state." + state) in heading.inner_text()
        assert page.locator("[data-deep-audit-literal]").all_text_contents()[:2] == [
            "Salvar", "Refresh <private>"
        ]
        assert page.locator("#deep-audits .metric > span").all_text_contents() == page.evaluate(
            "processing=>['files','reread',processing?'rate':'duration',processing?'remaining':'completed','mismatches'].map(key=>t('deepAuditProgress.'+key))",
            state in ("READY", "RUNNING"),
        )
        assert page.locator("#deep-audits .metric b").first.inner_text() == page.evaluate(
            "fmt(1234)+' / '+fmt(5678)"
        )
        assert page.evaluate("new Date(data.audits[0].started_at).toLocaleString(raijinLocale())") in page.locator(
            "#deep-audits .audit-progress-meta"
        ).inner_text()
        if state in ("READY", "RUNNING"):
            assert page.locator("#deep-audits .metric b").nth(2).inner_text() == "0 Mbps"
            assert page.locator("#deep-audits .metric b").nth(3).inner_text() == page.evaluate(
                "t('deepAuditProgress.calculating')"
            )
        else:
            assert page.locator("#deep-audits details").evaluate("node=>node.open") is True
            assert page.locator("#deep-audits summary:focus").count() == 1
            assert page.locator("#deep-audits .metric b").nth(3).inner_text() == page.evaluate(
                "new Date(data.audits[0].completed_at).toLocaleString(raijinLocale())"
            )
    assert page.evaluate("calls") == ["/api/deep-audits"]
    assert page.locator("#deep-audits [title]").count() == 0


def test_inflight_snapshot_survives_locale_change_without_restarting_read(progress):
    page = progress
    page.evaluate("""()=>{
      window.api=path=>{calls.push(path);return new Promise(resolve=>window.finish=()=>resolve(data))};
      window.pending=loadDeepAuditPanel();
    }""")
    page.wait_for_function("typeof finish==='function'")
    page.evaluate("setLanguage('en')")
    page.evaluate("finish()")
    assert page.evaluate("pending") is True
    assert page.locator("#deep-audits summary").inner_text().endswith("Waiting")
    assert page.evaluate("calls") == ["/api/deep-audits"]


@pytest.mark.parametrize("error", ["Paused: deep audit queue paused by operator", "Salvar <AWS Request-64>"])
def test_retained_failure_preserves_expansion_and_literal_error(progress, error):
    page = progress
    page.evaluate("error=>{data.audits[0].task_state='PAUSED';data.audits[0].error=error}", error)
    assert page.evaluate("loadDeepAuditPanel()") is True
    page.locator("#deep-audits summary").click()
    page.evaluate("()=>{window.api=async path=>{calls.push(path);throw new Error('offline')}}")
    assert page.evaluate("loadDeepAuditPanel()") is False
    page.locator("#deep-audits summary").focus()
    page.evaluate("setLanguage('en')")
    assert page.locator("#deep-audits details").evaluate("node=>node.open") is True
    assert page.locator("#deep-audits summary:focus").count() == 1
    assert page.locator("#deep-audits .error").inner_text() == error
    assert "previous data retained" in page.locator('[data-panel-read-error="#deep-audits"]').inner_text()
    assert page.locator("#deep-audit-controls button").is_disabled()
    assert page.evaluate("calls.length") == 2


def test_empty_and_missing_values_are_distinct_from_zero(progress):
    page = progress
    page.evaluate("()=>{data.audits[0].rate_mbps=null;data.audits[0].completed_at=null;data.audits[0].started_at='invalid'}")
    assert page.evaluate("loadDeepAuditPanel()") is True
    page.evaluate("setLanguage('en')")
    page.locator("#deep-audits summary").click()
    assert page.locator("#deep-audits .metric b").nth(2).inner_text() == "— Mbps"
    assert "Invalid Date" not in page.locator("#deep-audits").inner_text()
    assert page.locator("#deep-audits .metric b").nth(4).inner_text() == "0"
    page.evaluate("data={queue_paused:false,audits:[]}")
    assert page.evaluate("loadDeepAuditPanel()") is True
    for language in ("pt", "en"):
        page.evaluate("setLanguage", language)
        assert page.locator("#deep-audits").inner_text() == page.evaluate("t('deepAuditProgress.empty')")
    assert page.evaluate("calls.length") == 2
