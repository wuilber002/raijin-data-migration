"""The persisted AWS/OCI comparison can be relocalized without another read."""

import json
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


def test_comparison_localizes_values_notes_and_accessible_name_without_refetch(page):
    shell = Path('app/static/index.html').read_text()
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""catalogs => {
      window.locale='pt-BR';window.selectedSource=5;window.raijinSelectedProjectId=2;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.fmt=value=>new Intl.NumberFormat(locale).format(value);
      window.bytes=value=>fmt(value)+' B';
      window.escape=String;
      window.sources=[{id:5,discovery_objects_inserted:1234,inventory_size_bytes:1000,
        destination_validation:{at:'now',found_objects:1230,found_bytes:950,missing:4,missing_bytes:50}}];
      document.body.insertAdjacentHTML('beforeend','<section id="source-summary"></section>');
      window.loadSummary=async()=>{
        calls.push(selectedSource);
        $('#source-summary').innerHTML='<p class="hint">Object states</p><div id="source-summary-exports"></div>';
      };
    }""", catalogs)
    page.add_script_tag(content=shell[shell.index('function destinationReconciliationMarkup('):
                                      shell.index('const loadSummaryWithContinuousSourceConfiguration=')])
    page.evaluate('loadSummary()')
    comparison = page.locator('.destination-reconciliation')
    assert comparison.get_attribute('aria-label') == 'Comparação da validação entre AWS e OCI'
    assert '1.234' in comparison.inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert comparison.get_attribute('aria-label') == 'AWS and OCI destination validation comparison'
    assert '1,234' in comparison.inner_text()
    assert '4 missing' in comparison.inner_text()
    assert page.evaluate('calls') == [5]
    page.evaluate("selectedSource=6;locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert comparison.get_attribute('aria-label') == 'AWS and OCI destination validation comparison'
    page.evaluate("selectedSource=5;sources[0].destination_validation={at:'now'};loadSummary()")
    assert 'não registrou os totais do OCI' in comparison.inner_text()
