"""Verify the permission indicators using the production decorator and CSS."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_permission_icons_wrap_only_in_table_and_keep_help():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    css = shell[shell.index('  .permission-probe-icons{'):shell.index('  .permission-validation-time{')]
    start = shell.index('    const openAwsPermissionReportWithProbeIndicators=')
    script = shell[start:shell.index('    const operationalCertificationStreams=', start)]
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': 1200, 'height': 700})
        page.set_content('''<style>.help{display:inline-block;width:16px;height:16px;border:1px solid;border-radius:50%}</style>
            <div id="project-aws-permissions-content"><table><tbody><tr><td>
              <span class="permission-capability-with-led"><span>●</span><span><span id="name">Capacidade de teste</span>
              <span class="help" tabindex="0" aria-label="Teste real" data-help="Teste real">🔎</span></span></span>
              <span class="help" tabindex="0" aria-label="Altera recursos" data-help="Altera recursos">🛠️</span>
            </td></tr></tbody></table><section class="permission-operational-chain"><ol><li>
              <span id="step">Etapa Batch</span> <span class="help" tabindex="0" aria-label="Operação real" data-help="Operação real">🔎</span>
            </li></ol></section></div>''')
        page.add_style_tag(content=css)
        page.add_script_tag(content='let openAwsPermissionReport=()=>{};\n'+script+'\nopenAwsPermissionReport({})')
        result = page.evaluate('''() => {
          const name=document.querySelector('#name').getBoundingClientRect();
          const icons=[...document.querySelectorAll('.permission-probe-icons .help')];
          const step=document.querySelector('#step').getBoundingClientRect();
          const batch=document.querySelector('.permission-operational-chain li .help');
          return {count:icons.length, below:icons.every(i=>i.getBoundingClientRect().top>=name.bottom),
            accessible:icons.every(i=>i.tabIndex===0 && i.dataset.help && i.getAttribute('aria-label')),
            borders:icons.map(i=>getComputedStyle(i).borderTopWidth),
            batchBorder:getComputedStyle(batch).borderTopWidth,
            batchInline:Math.abs(batch.getBoundingClientRect().top-step.top)<5};
        }''')
        assert result == {'count': 2, 'below': True, 'accessible': True,
                          'borders': ['0px', '0px'], 'batchBorder': '0px', 'batchInline': True}
        browser.close()
