"""Real update-confirmation markup and styles: 30% wider, no mobile overflow."""
import os
from pathlib import Path

import pytest
from test_copy_retry_browser import production_styles

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.mark.parametrize('width',[1280,1024,760,600,390,320])
def test_update_confirmation_is_thirty_percent_wider_and_responsive(width,tmp_path):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    source=Path('app/static/console-auth-ui.js').read_text()
    maintenance=Path('app/static/maintenance-ui.js').read_text()
    markup=source[source.index('    const updateModal = document.createElement("section");'):
                  source.index('    applyAuthTranslations(updateModal);')]
    preview=maintenance[maintenance.index('  const esc ='):maintenance.index('  function ensureBanner()')]
    impact=source[source.index('    const updateImpactMarkup ='):source.index('    const showUpdateWorkflow =')]
    confirmation=source[source.index('      const confirmLabel=maintenancePreview.active'):
                        source.index('      updateModal.querySelector("h2").dataset.consoleI18n = "Confirme')]
    with playwright.sync_playwright() as tool:
        browser=tool.chromium.launch(headless=True,args=['--no-sandbox'])
        page=browser.new_page(viewport={'width':width,'height':800})
        page.set_content('<html><head></head><body></body></html>')
        page.add_style_tag(content=production_styles(shell))
        page.add_script_tag(content=maintenance[maintenance.index("  const style=document.createElement('style');"):
                                               maintenance.rindex('  void refresh();')])
        page.add_script_tag(content=markup+preview+'''
          const uiText=value=>value;
          const escapeHtml=esc;
          const updateWorkflowContent=updateModal.querySelector('#console-update-workflow-content');
          const latestUpdateState={available_revision:'e118130beb54e38fb44a7758bfa91c24b2b2783a',
            impact:{classification:'FULL_PLATFORM',components:['WEB_UI'],transfer_impact:'CONTROLLED_PAUSE',required_database_schema_revision:24}};
          const maintenancePreview={active:true,capability_ready:true,categories:{
            running_tasks:{count_lower_bound:1,items:[]},pending_tasks:{count_lower_bound:6,items:[]},
            discovery:{count_lower_bound:0,items:[]},transfer_leases:{count_lower_bound:2,items:[]},
            external_restores:{count_lower_bound:2,items:[]},transfer_backlog:{more:true,count_lower_bound:21,items:[]}}};
          window.raijinMaintenance={previewMarkup};
          window.t=key=>({'updateCancel.installDuringMaintenance':'Install update during maintenance'})[key]||key;
        '''+impact+confirmation+'''
          updateModal.querySelector('h2').textContent='Confirme a instalação da atualização';
          updateModal.querySelector('#console-update-workflow-cancel').textContent='Cancelar';
          updateModal.classList.remove('hidden');
        ''')
        panel=page.locator('.console-update-workflow-panel')
        bounds=panel.bounding_box()
        assert abs(bounds['width']-min(560*1.3,width-32))<=1
        assert bounds['x']>=0 and bounds['x']+bounds['width']<=width
        assert panel.evaluate('node=>node.scrollWidth<=node.clientWidth+1')
        assert page.locator('.maintenance-preview details').count()==6
        assert page.get_by_text('e118130beb54e38fb44a7758bfa91c24b2b2783a',exact=True).is_visible()
        confirm=page.locator('#console-update-workflow-confirm')
        assert not confirm.is_disabled()
        assert confirm.inner_text() == 'Install update during maintenance'
        confirm.scroll_into_view_if_needed()
        for button in page.locator('.modal-actions button').all():
            box=button.bounding_box()
            assert box['x']>=bounds['x'] and box['x']+box['width']<=bounds['x']+bounds['width']
        page.screenshot(path=str(tmp_path/f'update-confirmation-{width}.png'))
        browser.close()
