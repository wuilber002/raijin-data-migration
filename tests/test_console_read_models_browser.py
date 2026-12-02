"""Opt-in real-browser checks for known/unknown/stale persisted summaries."""

import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in isolated Chromium UI tests")


@pytest.mark.parametrize("unknown,stale,partial", [(True, False, False), (False, True, False),
                                                  (False, False, False), (False, False, True)])
def test_summary_keeps_six_cards_and_never_displays_unknown_as_zero(unknown, stale, partial):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    functions = shell[shell.index("  async function openProjectExecutiveSummaryModal()"):
                      shell.index("  function closeProjectClosureModal()")]
    styles = "\n".join(re.findall(r"<style>(.*?)</style>", shell, re.S))
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1920, "height": 1080})
        page.set_content('''<section id="project-executive-summary-modal" class="modal">
          <div class="modal-panel wide project-executive-summary-panel">
          <h2 id="project-executive-summary-title"></h2>
          <button id="project-executive-summary-export">Exportar CSV</button>
          <div id="project-executive-summary-content"></div></div></section>''')
        page.add_style_tag(content=styles)
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinSelectedProjectId=1;
          window.openModal=()=>{};window.raijinLocale=()=> 'pt-BR';
          window.fmt=v=>Number(v).toLocaleString('pt-BR');
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.calls=[];window.api=async path=>{calls.push(path);return window.response};
        }''')
        value = None if unknown else 0
        page.evaluate("data => window.response=data", {
            "project_id": 1, "project_name": "Projeto teste", "source_count": 1,
            "total_files": value, "total_size_bytes": value, "total_oci_files": value,
            "total_oci_size_bytes": value, "total_copied_percentage": value,
            "inventory_available": not unknown,
            "read_model": {"availability": "STALE" if stale else "AVAILABLE", "version": 37,
                           "computed_at": "2026-12-02T12:00:00Z"},
            "sources": [{"source_name": "<img src=x onerror=alert(1)>",
                         "inventory_status": "UNKNOWN" if unknown else "COMPLETE",
                         "partial_inventory": {"is_rediscovery": partial, "last_complete_available": not unknown,
                             "source_status": "DISCOVERING", "totals": {"objects": 17, "bytes": 1000}},
                         "aws": {"bucket_files": value, "bucket_size_bytes": value},
                         "oci": {"bucket_files": value, "bucket_size_bytes": value},
                         "percentage": {"size": value}}],
        })
        page.add_script_tag(content=functions)
        page.evaluate("openProjectExecutiveSummaryModal()")
        content = page.locator("#project-executive-summary-content")
        cards = content.locator(".project-executive-summary-metrics .metric")
        assert cards.count() == 6
        assert len({round(card.bounding_box()["y"]) for card in cards.all()}) == 1
        assert page.locator("#project-executive-summary-export").is_disabled() == unknown
        assert content.locator("img").count() == 0
        assert "Versão 37" in content.inner_text()
        if unknown:
            assert content.locator("tbody").inner_text().count("Preparando") >= 5
            for index in (2, 3, 4, 5):
                assert cards.nth(index).locator("b").inner_text() == "Preparando"
        else:
            assert "0,00%" in content.locator("tbody").inner_text()
            assert cards.nth(2).locator("b").inner_text() == "0"
        if stale:
            assert "Dados desatualizados — última versão preservada." in content.inner_text()
        if partial:
            notice = content.locator("[data-partial-inventory]")
            assert "17 arquivo(s)" in notice.inner_text()
            assert "Último inventário completo preservado." in notice.inner_text()
            assert cards.nth(2).locator("b").inner_text() == "0"
        assert page.evaluate("calls.length") == 1
        browser.close()
