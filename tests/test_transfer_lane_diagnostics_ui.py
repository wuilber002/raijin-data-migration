"""Render the real lane decorator; no API/server/cloud operations."""

from pathlib import Path
import json
import re

import pytest

playwright = pytest.importorskip('playwright.sync_api')
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope='module')
def browser():
    with playwright.sync_playwright() as tool:
        current = tool.chromium.launch(headless=True, args=['--no-sandbox'])
        try:
            yield current
        finally:
            current.close()


@pytest.mark.parametrize('case', ['mixed', 'failed-only', 'drained', 'retry', 'copying', 'zero-byte', 'healthy'])
def test_failure_notice_preserves_actual_lane_decision_and_does_not_claim_global_block(browser, case, tmp_path):
    page = browser.new_page(viewport={'width': 1440, 'height': 1000})
    page.route('**/*', lambda route: route.abort())
    raw = (ROOT/'app/static/index.html').read_text(encoding='utf-8')
    marker = raw.index('  // The queue is a source-wide flow.')
    script = raw[marker:raw.index('</script>', marker)]
    page.set_content('<div id="transfer-queue"></div>')
    for style in re.findall(r'<style[^>]*>(.*?)</style>', raw, flags=re.S):
        page.add_style_tag(content=style)
    page.add_script_tag(content=r'''
      const $=selector=>document.querySelector(selector);
      const fmt=n=>String(n), bytes=n=>`${n} B`, duration=n=>`${n}s`;
      const raijinLocale=()=> 'pt-BR';
      const escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;')
        .replaceAll('>','&gt;').replaceAll('"','&quot;');
      let renderTransferQueue=()=>{
        $('#transfer-queue').innerHTML='<div class="queue-operations-grid"><section class="lane-operation"></section></div>';
      };
    ''')
    catalog = json.loads((ROOT/'app/static/locales/pt-BR.json').read_text())
    page.evaluate(r"""catalog=>{
      window.t=(key,values={})=>(catalog[key]||key)
        .replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalog)
    page.add_script_tag(content=script)
    lane = dict(available_items=452524, available_bytes=559540000, failed_items=2,
        failed_bytes=1410, bytes=559541410, items=452526, backlog_eta_seconds=4,
        next_decision=dict(state='READY_FOR_DISPATCH', source_name='netskope', wave_id=67,
            wave_name='netskope-wave-001', priority_score=20, size_bytes=700, reason='Ready'),
        idle_diagnosis=dict(state='READY', message='Fila pronta'))
    if case == 'failed-only':
        lane.update(available_items=0, available_bytes=0, next_decision={},
            idle_diagnosis=dict(state='NO_ELIGIBLE_ITEMS', message='Nenhum item elegível'))
    elif case == 'drained':
        lane.update(next_decision={}, idle_diagnosis=dict(state='DRAINED', message='Pausa solicitada pelo operador'))
    elif case == 'retry':
        lane.update(available_items=0, available_bytes=0, retry_items=3, retry_bytes=300,
            next_decision={}, idle_diagnosis=dict(state='RETRY_WAIT', message='Aguardando nova tentativa'))
    elif case == 'copying':
        lane.update(available_items=0, available_bytes=0, leased_items=1, leased_bytes=700,
            active_items=1, active_bytes=700, next_decision={},
            idle_diagnosis=dict(state='TRANSFERRING', message='Cópia em andamento'))
    elif case == 'zero-byte':
        lane.update(available_items=10, available_bytes=0)
    elif case == 'healthy':
        lane.update(failed_items=0, failed_bytes=0)
    page.evaluate('(continuous_lane)=>renderTransferQueue({continuous_lane})', lane)
    text = page.locator('.lane-operation').inner_text()
    assert 'Transferência bloqueada por falha permanente' not in text
    assert 'BLOQUEADA' not in page.locator('.lane-drain-eta').inner_text()
    if case == 'healthy':
        assert page.locator('.lane-drain-eta b').inner_text() == '4s'
        assert 'exigem revisão' not in text
    else:
        assert '2 objeto(s) / 1410 B' in text and 'não bloqueia por si só' in text
        assert page.locator('.lane-drain-eta b').inner_text() == ('PENDÊNCIAS' if case == 'failed-only' else 'PARCIAL')
    if case in {'mixed', 'zero-byte', 'healthy'}:
        assert 'Próxima decisão: despacho elegível.' in text and 'netskope / #67' in text
    elif case == 'retry':
        assert catalog['transferLane.idleMessage.RETRY_WAIT'] in text
    else:
        assert lane['idle_diagnosis']['message'] in text
    if case == 'mixed':
        assert '452524 objetos' in text
        page.screenshot(path=str(tmp_path/'transfer-lane-partial-failure-desktop.png'), full_page=True)
        page.set_viewport_size({'width': 390, 'height': 844})
        assert page.locator('.lane-decision').is_visible()
        page.screenshot(path=str(tmp_path/'transfer-lane-partial-failure-mobile.png'), full_page=True)
    page.close()
