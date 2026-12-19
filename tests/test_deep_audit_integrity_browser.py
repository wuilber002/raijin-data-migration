"""A bad audit snapshot must not fabricate an empty or unpaused queue."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="view-queue" class="active"><span id="deep-audit-controls"></span><section><div id="deep-audits">Initial</div></section></div>')
        page.evaluate('''()=>{
          window.$=selector=>document.querySelector(selector);window.raijinLocale=()=> 'pt-BR';
          window.escape=x=>String(x??'');window.duration=String;window.fmt=String;window.bytes=String;
          window.data={queue_paused:true,audits:[{task_id:1,wave_id:2,task_state:'PAUSED',
            project_name:'projeto',wave_name:'wave',bytes_total:1,bytes_checked:0,
            objects_checked:0,objects_total:1,failed:0,rate_mbps:0}]};
          window.api=async()=>data;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        html = Path('app/static/index.html').read_text()
        script = 'function renderDeepAudits(data)' + html.split('function renderDeepAudits(data)', 1)[1].split('\nconst observabilityTitles=', 1)[0]
        page.add_script_tag(content=script)
        yield page
        browser.close()


@pytest.mark.parametrize('bad', [None, {}, {'audits': []}, {'queue_paused': True},
    {'queue_paused': 'false', 'audits': []}, {'queue_paused': False, 'audits': [None]},
    {'queue_paused': False, 'audits': [{'task_id': 0, 'wave_id': 2}]},
    {'queue_paused': False, 'audits': [{'task_id': 1, 'wave_id': 2}] * 26}])
def test_invalid_snapshot_preserves_result_and_disables_action_then_recovers(page, bad):
    assert page.evaluate('loadDeepAuditPanel()')
    button = page.locator('#deep-audit-controls button')
    assert button.inner_text() == 'Retomar fila'
    assert page.locator('[data-task-id="1"]').count() == 1
    page.evaluate('value=>window.data=value', bad)
    assert not page.evaluate('loadDeepAuditPanel()')
    assert page.locator('[data-task-id="1"]').count() == 1
    assert page.locator('#deep-audit-controls button').is_disabled()
    assert 'dados anteriores preservados' in page.locator('[data-panel-read-error="#deep-audits"]').inner_text()
    page.evaluate('''()=>window.data={queue_paused:true,audits:[{task_id:1,wave_id:2,task_state:'PAUSED',
      project_name:'projeto',wave_name:'wave',bytes_total:1,bytes_checked:0,objects_checked:0,
      objects_total:1,failed:0,rate_mbps:0}]}''')
    assert page.evaluate('loadDeepAuditPanel()')
    assert page.locator('#deep-audit-controls button').is_enabled()
    assert page.locator('#deep-audit-controls button').inner_text() == 'Retomar fila'


def test_empty_valid_snapshot_displays_no_audits_and_pause_action(page):
    page.evaluate('window.data={queue_paused:false,audits:[]}')
    assert page.evaluate('loadDeepAuditPanel()')
    assert 'Nenhuma auditoria' in page.locator('#deep-audits').inner_text()
    assert page.locator('#deep-audit-controls button').inner_text() == 'Pausar fila'


def test_invalid_first_snapshot_does_not_assert_queue_is_empty(page):
    page.evaluate('window.data={}')
    assert not page.evaluate('loadDeepAuditPanel()')
    assert 'Nenhuma auditoria' not in page.locator('#deep-audits').inner_text()
    assert 'Informações indisponíveis' in page.locator('[data-panel-read-error="#deep-audits"]').inner_text()
    assert 'Carregando auditorias…' in Path('app/static/index.html').read_text()
