"""Audit queue actions preserve localized feedback without replaying writes."""

import json
import os
from pathlib import Path

import pytest

from test_deep_audit_integrity_browser import page

pytestmark = pytest.mark.skipif(
    os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests"
)


@pytest.mark.parametrize("pause", [True, False])
@pytest.mark.parametrize("initial,target", [("pt-BR", "en-US"), ("en-US", "pt-BR")])
@pytest.mark.parametrize("outcome", ["confirmed", "refresh_failed", "uncertain", "invalid"])
def test_queue_action_localizes_pending_and_result_without_replay(page, pause, initial, target, outcome):
    catalogs = {
        language: json.loads(Path(f"app/static/locales/{language}.json").read_text())
        for language in ("pt-BR", "en-US")
    }
    page.evaluate(r"""({catalogs,initial,pause,outcome})=>{
      window.locale=initial;window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.calls=[];window.reads=[];window.notices=[];
      window.say=(message,level)=>notices.push({message,level});
      window.api=path=>{calls.push(path);return new Promise((resolve,reject)=>{
        window.finish=()=>outcome==='uncertain'?reject(new Error('OCI Request-64')):
          resolve(outcome==='invalid'?{}:{paused:1234,resumed:1234});
      })};
      window.loadHealth=async()=>{reads.push('health');if(outcome==='refresh_failed')throw new Error('offline')};
      window.loadTasks=async()=>{reads.push('tasks')};
      window.loadEvents=async()=>{reads.push('events')};
      renderDeepAuditControls({queue_paused:!pause});
      $('#deep-audit-controls button').focus();
      window.buttonBefore=$('#deep-audit-controls button');
    }""", {"catalogs": catalogs, "initial": initial, "pause": pause, "outcome": outcome})
    page.evaluate("""target=>{
      locale=target;document.dispatchEvent(new Event('raijin:language-changed'));
    }""", target)
    assert page.evaluate("document.activeElement===buttonBefore") is True
    assert page.locator("#deep-audit-controls button").inner_text() == catalogs[target][
        "deepAuditQueue.pause" if pause else "deepAuditQueue.resume"
    ]
    page.locator("#deep-audit-controls button").click()
    page.evaluate("toggleDeepAuditQueue(true);toggleDeepAuditQueue(false)")
    assert page.locator("#deep-audit-controls button").is_disabled()
    page.evaluate("""initial=>{
      locale=initial;document.dispatchEvent(new Event('raijin:language-changed'));
    }""", initial)
    assert page.locator("#deep-audit-controls button").is_disabled()
    page.evaluate("finish()")
    page.wait_for_function("!deepAuditQueuePending")
    page.wait_for_function("notices.length>0")
    if outcome == "refresh_failed":
        page.wait_for_function("notices.length===2")
    keys = {
        "confirmed": ["paused" if pause else "resumed"],
        "refresh_failed": ["paused" if pause else "resumed", "refreshFailed"],
        "uncertain": ["uncertain"],
        "invalid": ["uncertain"],
    }[outcome]
    for language in (initial, target):
        page.evaluate("""language=>{
          locale=language;document.dispatchEvent(new Event('raijin:language-changed'));
        }""", language)
        details = (catalogs[language]["deepAuditQueue.invalid"]
                   if outcome == "invalid" else "OCI Request-64")
        expected = [
            catalogs[language]["deepAuditQueue." + key]
            .replace("{{count}}", "1234").replace("{{details}}", details)
            for key in keys
        ]
        assert page.evaluate("notices.map(n=>n.message())") == expected
    assert page.evaluate("calls") == ["/api/deep-audits/" + ("pause" if pause else "resume")]
    assert page.evaluate("reads") == (
        ["health", "tasks", "events"] if outcome in ("confirmed", "refresh_failed") else []
    )
    assert page.evaluate("$('#deep-audit-controls button')===buttonBefore") is True
    assert page.locator("#deep-audit-controls button").is_enabled()


def test_language_switch_preserves_disabled_stale_control(page):
    page.evaluate("""()=>{
      renderDeepAuditControls({queue_paused:true});
      $('#deep-audit-controls button').disabled=true;
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert page.locator("#deep-audit-controls button").is_disabled()
