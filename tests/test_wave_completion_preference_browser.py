"""The actual Queue decorator localizes completion decisions without cloud reads."""
import json
import os
from pathlib import Path

import pytest
from app.wave_completion_preference import REASON
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium")


def test_completion_reason_relocalizes_in_queue_and_dispatch_history(browser):
    page = browser.new_page()
    page.route("**/*", lambda route: route.abort())
    html = Path("app/static/index.html").read_text()
    start = html.index("  // The queue is a source-wide flow.")
    script = html[start:html.index("</script>", start)]
    catalogs = {language: json.loads(Path(f"app/static/locales/{language}.json").read_text())
                for language in ("en-US", "pt-BR")}
    page.set_content('<div id="transfer-queue"></div>')
    page.add_script_tag(content="""
      const $=selector=>document.querySelector(selector);
      const fmt=n=>String(n),bytes=n=>String(n)+' B',duration=n=>String(n)+' s';
      const raijinLocale=()=>window.language;
      const escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
      let renderTransferQueue=()=>{$('#transfer-queue').innerHTML=
        '<div class="queue-operations-grid"><section class="lane-operation"></section></div>'};
    """)
    page.evaluate(r"""catalogs=>{
      window.language='en-US';window.t=(key,values={})=>(catalogs[language][key]||key)
        .replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)
    page.add_script_tag(content=script)
    lane = dict(available_items=1, available_bytes=1, backlog_eta_seconds=1,
        next_decision=dict(state="READY_FOR_DISPATCH", source_name="source", wave_id=140,
            wave_name="finishing", priority_score=20, size_bytes=1, reason=REASON),
        recent_dispatches=[dict(at="2026-12-29T00:00:00Z", items=1, bytes=1,
            state="COMPLETED", priority_score=20, reason=REASON+"; original decision")])
    for language in ("en-US", "pt-BR"):
        page.evaluate("(language)=>window.language=language", language)
        page.evaluate("(continuous_lane)=>renderTransferQueue({continuous_lane})", lane)
        page.locator(".lane-dispatches").evaluate("node=>node.open=true")
        text = page.locator("#transfer-queue").inner_text()
        assert text.count(catalogs[language]["transferLane.completionPreference"]) == 2
        if language == "pt-BR":
            assert "Wave completion golden rule:" not in text
    page.close()
