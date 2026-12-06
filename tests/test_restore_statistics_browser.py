"""Real restore renderer, shared production styles, no server/cloud calls."""
import os
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope='module')
def browser():
    pw = pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as p:
        current = p.chromium.launch(headless=True, args=['--no-sandbox'])
        yield current
        current.close()


def render(browser, width=1440):
    page = browser.new_page(viewport={'width': width, 'height': 1000})
    page.route('**/*', lambda route: route.abort())
    shell = (ROOT / 'app/static/index.html').read_text()
    page.set_content('<section class="card"><h2>Restores e transferência contínua</h2><div id="transfer-queue"></div></section>')
    for style in re.findall(r'<style[^>]*>(.*?)</style>', shell, re.S):
        page.add_style_tag(content=style)
    page.add_script_tag(content='''
      const $=selector=>document.querySelector(selector);
      const raijinLocale=()=> 'pt-BR';
      const fmt=n=>Number(n).toLocaleString('pt-BR');
      const bytes=n=>`${n} B`,duration=n=>`${n}s`;
      const escape=value=>String(value??'').replaceAll('&','&amp;')
        .replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      let renderTransferQueue=()=>{};
      let addRestoreAvailabilityIndicators=()=>{};
      window.showQueuedRestore=id=>window.openedWave=id;
    ''')
    # The authoritative renderer and its state-help/planned-table decorator.
    for marker in ('  // Day-to-day operations are two independent flows.',
                   '    const renderQueueBase=renderTransferQueue;'):
        start = shell.index(marker)
        if marker.startswith('    const'):
            start = shell.rfind('  (()=>{', 0, start)
        page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    return page


def wave(**changes):
    result = dict(wave_id=109, wave_name='source-wave-109', status='RESTORING',
        operational_state='RESTORING', total_files=4, total_bytes=1000,
        restored_files=2, restored_bytes=600, transferred_files=1, transferred_bytes=200,
        failed_files=1, failed_bytes=50, restore=dict(requested_at='2026-12-05T00:00:00Z'))
    result.update(changes)
    return result


def test_metrics_have_aligned_baselines_icons_and_numeric_stage_totals(browser, tmp_path):
    page = render(browser)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.evaluate('waves=>renderTransferQueue({waves})', [wave()])
    panel = page.locator('.restore-operation')
    assert panel.locator('table').count() == 1
    assert [text.replace(' i', '').strip() for text in panel.locator('th').all_text_contents()] == [
        'Wave', 'Estado', 'Totais', 'Restore', 'Transfer', 'Failure', 'Progresso']
    row = panel.locator('tbody tr').first
    values = [cell.inner_text() for cell in row.locator('td').all()]
    assert values[2:] == ['4\n1.000,00 B', '2\n600,00 B', '1\n200,00 B', '1\n50,00 B', '25,0%\n20,0%']
    assert row.locator('svg[fill="none"][aria-hidden="true"]').count() == 2
    assert 'Entrega confirmada no OCI' in panel.locator('th').last.locator('.help').get_attribute('data-help')
    page.locator('.queue-wave-link').click()
    assert page.evaluate('openedWave') == 109
    boxes = row.locator('.queue-metric-line').evaluate_all('items=>items.map(el=>({y:el.getBoundingClientRect().y,h:el.getBoundingClientRect().height,font:getComputedStyle(el).fontSize}))')
    assert len({round(box['y'], 1) for box in boxes[::2]}) == 1
    assert len({round(box['y'], 1) for box in boxes[1::2]}) == 1
    assert len({box['font'] for box in boxes}) == 1
    assert panel.locator('table').evaluate('el=>el.scrollWidth<=el.parentElement.clientWidth')
    page.screenshot(path=str(tmp_path / 'restores-statistics-desktop.png'), full_page=True)
    page.set_viewport_size({'width': 390, 'height': 844})
    assert panel.locator('.queue-table-wrap').evaluate('el=>el.scrollWidth>el.clientWidth && getComputedStyle(el).overflowX==="auto"')
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    assert not errors
    page.close()


@pytest.mark.parametrize('case', ['empty', 'planned', 'mixed', 'zero-byte', 'complete', 'missing-failures', 'long-state'])
def test_empty_planned_zero_and_large_values_remain_readable(browser, case):
    page = render(browser)
    data = wave()
    waves = [data]
    planned = wave(wave_id=110, status='RESTORE_SCHEDULED', operational_state='RESTORE SCHEDULED',
        planned_restore_at='2030-01-01T00:00:00Z', total_files=0, total_bytes=0, restore={})
    if case == 'empty':
        waves = []
    elif case == 'planned':
        waves = [planned]
    elif case == 'mixed':
        waves = [planned, data]
    elif case == 'zero-byte':
        data.update(total_bytes=0, restored_bytes=0, transferred_bytes=0)
    elif case == 'complete':
        data.update(total_files=2494, total_bytes=5*1024**4, restored_files=2494,
            restored_bytes=5*1024**4, transferred_files=2494, transferred_bytes=5*1024**4)
    elif case == 'missing-failures':
        del data['failed_files'], data['failed_bytes']
    elif case == 'long-state':
        data.update(operational_state='RESTORE REAPPROVAL REQUIRED', total_files=7654322, total_bytes=1.27*1024**5)
    page.evaluate('waves=>renderTransferQueue({waves})', waves)
    panel = page.locator('.restore-operation')
    assert panel.locator('table').count() == 1
    assert 'NaN' not in panel.inner_text() and 'Infinity' not in panel.inner_text()
    if case == 'empty':
        assert panel.locator('td[colspan="7"]').inner_text() == 'Nenhuma wave aguardando restore.'
    elif case == 'mixed':
        assert panel.locator('.queue-wave-link').all_text_contents() == ['#109', '#110']
    elif case == 'complete':
        assert '5,00 TB' in panel.inner_text()
        assert panel.locator('tbody td').last.inner_text() == '100%\n100%'
    elif case == 'zero-byte':
        assert panel.locator('tbody td').last.inner_text() == '25,0%\n0,0%'
    elif case == 'missing-failures':
        assert panel.locator('tbody td').nth(5).inner_text() == '—\n—'
    elif case == 'long-state':
        assert '1,27 PB' in panel.inner_text()
    page.close()
