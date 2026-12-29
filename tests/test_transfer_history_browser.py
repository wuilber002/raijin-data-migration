"""Opt-in Chromium checks using the real activity renderer, modal and chart."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in isolated Chromium tests')


def history(points=None):
    end = datetime(2026, 12, 3, 20, tzinfo=timezone.utc)
    start = end - timedelta(hours=6)
    if points is None:
        points = [(120, 100), (140, 1500), (18000, 500), (18020, 0)]
    return {'window_start': start.isoformat(), 'window_end': end.isoformat(),
            'points': [{'at': (start + timedelta(seconds=seconds)).isoformat(), 'mbps': rate}
                       for seconds, rate in points], 'gap_seconds': 60, 'truncated': False}


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    styles = Path('app/static/operational-shell.css').read_text() + '\n' + '\n'.join(re.findall(r'<style[^>]*>([\s\S]*?)</style>', html))
    modal = html[html.index('<div id="transfer-history-modal"'):html.index('<script src="/static/transfer-history.js">')]
    renderer = next(line for line in html.splitlines() if line.startswith('function renderActivity(activity,resources={})')).split('const loadHealthWithActivity=')[0]
    modal_helpers = next(line for line in html.splitlines() if line.startswith('const modalStack=[];'))
    escape_handler = next(line for line in html.splitlines() if line.startswith("document.addEventListener('keydown',event=>{if(event.key!=='Escape')"))
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        current = browser.new_page(viewport={'width': 1440, 'height': 950})
        current.set_content('<html><head><style>' + styles + '</style><style>' +
                            Path('app/static/transfer-history.css').read_text() +
                            '</style></head><body><div id="activity" class="grid activity-grid"></div><div id="activity-transfers"></div>' + modal + '</body></html>')
        current.add_script_tag(content='''
          window.$=s=>document.querySelector(s);
          window.fmt=value=>String(value||0); window.bytes=fmt;window.duration=v=>`${v}s`;
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('"','&quot;').replaceAll('<','&lt;');
          window.raijinLocale=()=> 'pt-BR';window.calls=[];
          window.api=async path=>{calls.push(path);if(window.fail)throw new Error('secret internal failure');return window.historyData};
        ''' + modal_helpers + renderer + escape_handler)
        current.evaluate('(data)=>{window.historyData=data}', history())
        current.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        current.add_script_tag(content=Path('app/static/transfer-history.js').read_text())
        current.evaluate('renderActivity({transfer_live_mbps:1100})')
        current.add_script_tag(content=Path('app/static/operational-shell.js').read_text())
        current.evaluate('OperationalShell.enhanceCards()')
        try:
            yield current
        finally:
            browser.close()


def test_stats_follow_visible_samples_and_refresh(page):
    data = history([(1, 0), (2, 5), (900, 2), (-2, 900), (1000, -1)])
    page.evaluate('data=>{window.historyData=data}', data)
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    stats = page.locator('.transfer-history-stats')
    stats.wait_for()
    assert stats.locator('dt').all_text_contents() == ['Mínimo', 'Máximo', 'Média']
    assert stats.locator('dd').all_text_contents() == ['0 Mbps', '5 Mbps', '2,33 Mbps']
    assert len(page.evaluate('calls')) == 1
    page.evaluate('data=>{window.historyData=data}', history([]))
    page.locator('#transfer-history-refresh').click()
    stats.wait_for(state='detached')


@pytest.mark.parametrize('kind,endpoint', [
    ('rate', '/api/transfer-throughput-history'),
    ('files', '/api/transfer-file-history'),
])
@pytest.mark.parametrize('width', [390, 1440])
def test_history_click_is_confined_to_the_full_footer(page, kind, endpoint, width):
    page.set_viewport_size({'width': width, 'height': 950})
    card = page.locator(f'[data-history="{kind}"]')
    button = card.locator('.transfer-history-trigger')
    card.scroll_into_view_if_needed()
    card_box = card.bounding_box()
    foot = button.bounding_box()
    assert foot['width'] >= card_box['width'] - 30
    assert foot['y'] > card_box['y'] + card_box['height'] / 2
    assert foot['y'] + foot['height'] >= card_box['y'] + card_box['height'] - 15
    page.mouse.click(card_box['x'] + 5, card_box['y'] + card_box['height'] / 2)
    assert page.evaluate('calls') == []
    for offset in (4, foot['width'] - 4):
        page.mouse.click(foot['x'] + offset, foot['y'] + foot['height'] / 2)
        page.locator('#transfer-history-modal').wait_for(state='visible')
        page.keyboard.press('Escape')
    assert page.evaluate('calls') == [endpoint, endpoint]
    assert button.get_attribute('title') is None
    assert button.evaluate('node => node === document.activeElement')


def test_history_footer_translates_without_replacing_focused_button(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    button = page.locator('[data-history="files"] .transfer-history-trigger')
    assert button.inner_text() == 'Ver histórico · 6h'
    button.focus()
    page.evaluate("""catalogs=>{
      window.t=(key,{defaultValue})=>catalogs['en-US'][key]??defaultValue;
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""", catalogs)
    assert button.inner_text() == 'View history · 6h'
    assert 'rolling 15-second window' in page.locator('#transfer-history-modal .modal-panel > p').inner_text()
    assert button.get_attribute('data-popup-text') == 'View transferred file history for the last 6 hours'
    assert button.evaluate('node => node === document.activeElement')
    assert page.evaluate('calls') == []


def test_file_history_only_on_demand_and_switch_to_mbps(page):
    data = history([])
    data.update(total_files=12, points=[dict(at=data['window_start'], files=12, partial=True)])
    page.evaluate('data=>{window.historyData=data}', data)
    card = page.locator('[data-history="files"]')
    assert 'Arquivos transferidos' in card.inner_text()
    assert page.evaluate('calls') == []
    card.locator('button.transfer-history-trigger').click()
    chart = page.locator('.transfer-history-chart')
    chart.wait_for()
    assert '12 arquivos' in page.locator('#transfer-history-content').inner_text()
    stats = page.locator('.transfer-history-stats')
    assert stats.locator('dd').all_text_contents() == ['12 arquivos/min'] * 3
    page.set_viewport_size({'width':390,'height':844})
    assert stats.evaluate('el=>el.scrollWidth<=el.clientWidth')
    page.set_viewport_size({'width':1440,'height':950})
    chart.focus()
    assert 'intervalo parcial' in page.locator('#transfer-history-reading').inner_text()
    page.keyboard.press('Escape')
    page.evaluate('data=>{window.historyData=data}', history())
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    chart.wait_for()
    assert 'Mbps' in page.locator('#transfer-history-content').inner_text()
    assert page.evaluate('calls') == ['/api/transfer-file-history','/api/transfer-throughput-history']


def test_activity_distinguishes_unknown_values_from_confirmed_zero(page):
    page.evaluate('renderActivity({transfer_live_mbps:0,active_transfers:null},{cpu_percent:null})')
    cards=page.locator('#activity .metric')
    assert cards.nth(0).locator('b').inner_text() == '—'
    assert cards.nth(2).locator('b').inner_text() == '0 Mbps'
    assert cards.nth(3).locator('b').inner_text() == '— Mbps'
    assert 'indisponíveis' in page.locator('#activity-transfers').inner_text()
    page.evaluate('renderActivity({active_transfers:[]},{cpu_percent:0})')
    assert cards.nth(0).locator('b').inner_text() == '0%'
    assert 'Nenhuma onda' in page.locator('#activity-transfers').inner_text()
    page.evaluate("renderActivity({active_transfers:[{source_name:'s',wave_name:'w',wave_id:1,transferred_files:3,in_flight_files:null,total_files:null,transferred_bytes:0,in_flight_bytes:null,total_bytes:null,live_mbps:0}]})")
    row=page.locator('#activity-transfers tbody tr')
    assert '3 concluídos · — em cópia' in row.inner_text()
    assert '— / —' in row.inner_text()
    assert '0 Mbps' in row.inner_text()


def test_click_real_card_six_hour_graph_gaps_tooltip_and_keyboard(page, tmp_path):
    assert page.evaluate('calls') == []
    assert page.locator('[data-history="rate"] .transfer-history-trigger').count() == 1
    assert 'Taxa atual (15s)' in page.locator('[data-history="rate"]').inner_text()
    page.locator('[data-history="rate"] .operational-card-info').click()
    assert page.evaluate('calls') == []
    page.locator('[data-history="rate"] .transfer-history-trigger').click(position={'x':10, 'y':10})
    page.locator('.transfer-history-line').wait_for(state='attached')
    assert page.evaluate('calls') == ['/api/transfer-throughput-history']
    assert page.locator('.transfer-history-line').get_attribute('d').count('M') == 2
    assert page.locator('.transfer-history-line').get_attribute('d').count('L') == 2
    assert '1.500' in page.locator('#transfer-history-content').inner_text()
    assert '4 amostras' in page.locator('#transfer-history-content').inner_text()
    expected_end = page.evaluate("new Date(historyData.window_end).toLocaleTimeString('pt-BR',{hour:'2-digit',minute:'2-digit'})")
    assert page.locator('.transfer-history-chart text').all_text_contents()[-1] == expected_end
    chart = page.locator('.transfer-history-chart')
    chart.focus()
    chart.press('Home')
    assert '100 Mbps' in page.locator('#transfer-history-reading').inner_text()
    chart.press('ArrowRight')
    assert '1.500 Mbps' in page.locator('#transfer-history-reading').inner_text()
    chart.press('End')
    assert '0 Mbps' in page.locator('#transfer-history-reading').inner_text()
    box = chart.bounding_box()
    page.mouse.move(box['x'] + box['width'] * .08, box['y'] + 50)
    assert '100 Mbps' in page.locator('#transfer-history-reading').inner_text()
    # Tab is contained in the modal; Escape returns focus to the card button.
    chart.focus()
    chart.press('Tab')
    assert page.locator('#transfer-history-refresh').evaluate('(el)=>document.activeElement===el')
    page.screenshot(path=str(tmp_path / 'transfer-history-desktop.png'))
    page.keyboard.press('Escape')
    assert page.locator('#transfer-history-modal').is_hidden()
    assert page.locator('[data-history="rate"] .transfer-history-trigger').evaluate('(el)=>document.activeElement===el')
    # The normal dashboard renderer can replace its cards without losing the trigger.
    page.evaluate('renderActivity({transfer_live_mbps:2000})')
    page.locator('[data-history="rate"] .transfer-history-trigger').focus()
    page.keyboard.press('Enter')
    page.locator('.transfer-history-line').wait_for(state='attached')
    assert len(page.evaluate('calls')) == 2
    page.set_viewport_size({'width':390, 'height':844})
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    assert page.locator('#transfer-history-modal .modal-close').is_visible()
    page.screenshot(path=str(tmp_path / 'transfer-history-mobile.png'))


def test_empty_error_retry_zero_and_partial_history(page):
    page.evaluate('window.fail=true')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('#transfer-history-content .warning').wait_for()
    assert 'secret' not in page.locator('#transfer-history-content').inner_text()
    assert not page.locator('#transfer-history-refresh').is_disabled()
    page.evaluate('(data)=>{window.fail=false;window.historyData=data}', history([]))
    page.locator('#transfer-history-refresh').click()
    assert 'Nenhuma amostra' in page.locator('#transfer-history-content').inner_text()
    assert page.locator('.transfer-history-chart').count() == 0
    zero = history([(0,0), (20,0)])
    zero['truncated'] = True
    zero['invalid_samples'] = 1
    page.evaluate('(data)=>window.historyData=data', zero)
    page.locator('#transfer-history-refresh').click()
    page.locator('.transfer-history-line').wait_for(state='attached')
    assert 'Limite de amostras' in page.locator('#transfer-history-content').inner_text()
    assert 'inválidas' in page.locator('#transfer-history-content').inner_text()
    assert 'NaN' not in page.locator('.transfer-history-line').get_attribute('d')
    assert 'Infinity' not in page.locator('.transfer-history-line').get_attribute('d')


@pytest.mark.parametrize('invalid', [None, 'missing', {'wrong': []}])
def test_invalid_history_envelope_preserves_last_chart(page, invalid):
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('.transfer-history-line').wait_for(state='attached')
    old_path = page.locator('.transfer-history-line').get_attribute('d')
    page.evaluate('''invalid=>{if(invalid==='missing'){const copy={...historyData};delete copy.points;historyData=copy}
      else historyData={...historyData,points:invalid}}''', invalid)
    page.locator('#transfer-history-refresh').click()
    page.locator('#transfer-history-read-status.warning').wait_for()
    assert 'histórico anterior preservado' in page.locator('#transfer-history-read-status').inner_text()
    assert page.locator('.transfer-history-line').get_attribute('d') == old_path


def test_invalid_samples_are_not_fabricated_as_zero(page):
    page.evaluate('''()=>{historyData={...historyData,points:[{at:historyData.window_start,mbps:null},
      {at:historyData.window_end,mbps:0},null]}}''')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    assert '1 amostra' in page.locator('#transfer-history-content').inner_text()
    assert '1 amostras' not in page.locator('#transfer-history-content').inner_text()
    assert 'inválidas' in page.locator('#transfer-history-content').inner_text()
    assert 'Última amostra: 0 Mbps' in page.locator('#transfer-history-content').inner_text()
    assert page.locator('.transfer-history-dot').count() == 2  # one isolated sample and one cursor


def test_invalid_first_response_is_error_not_confirmed_empty(page):
    page.evaluate('historyData={...historyData,points:null}')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('#transfer-history-content .warning').wait_for()
    assert 'Não foi possível carregar' in page.locator('#transfer-history-content').inner_text()
    assert 'Nenhuma amostra' not in page.locator('#transfer-history-content').inner_text()


@pytest.mark.parametrize('field,value', [('truncated', 'false'), ('invalid_samples', -1), ('gap_seconds', -1)])
def test_invalid_history_metadata_preserves_last_chart(page, field, value):
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('.transfer-history-line').wait_for(state='attached')
    old_path = page.locator('.transfer-history-line').get_attribute('d')
    page.evaluate('''([field,value])=>historyData={...historyData,[field]:value}''', [field,value])
    page.locator('#transfer-history-refresh').click()
    page.locator('#transfer-history-read-status.warning').wait_for()
    assert page.locator('.transfer-history-line').get_attribute('d') == old_path


def test_render_failure_preserves_complete_previous_chart(page):
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('.transfer-history-line').wait_for(state='attached')
    old_path = page.locator('.transfer-history-line').get_attribute('d')
    page.evaluate('''()=>{window.originalCreateElementNS=document.createElementNS.bind(document);
      document.createElementNS=()=>{throw Error('synthetic render failure')}}''')
    page.locator('#transfer-history-refresh').click()
    page.locator('#transfer-history-read-status.warning').wait_for()
    assert page.locator('.transfer-history-line').get_attribute('d') == old_path
    page.evaluate('()=>{document.createElementNS=originalCreateElementNS}')
    page.locator('#transfer-history-refresh').click()
    page.wait_for_function("!document.querySelector('#transfer-history-refresh').disabled")
    page.locator('.transfer-history-line').wait_for(state='attached')
    assert page.locator('#transfer-history-read-status.warning').count() == 0


def test_transient_failure_recovers_and_close_cancels_retry(page):
    page.evaluate('''()=>{
      const original=window.setTimeout;window.setTimeout=(fn,ms,...args)=>original(fn,ms>=5000&&ms<11000?40:ms,...args);
      window.attempts=0;window.transient=true;
      window.api=async(_path,options)=>{if(!options.managedRead)throw Error('admissão não solicitada');attempts++;
        if(attempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        if(transient){const e=Error('temporário');e.status=503;throw e}return historyData};
    }''')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.wait_for_function('attempts>=2')
    assert page.locator('#transfer-history-refresh').is_disabled()
    page.evaluate('transient=false')
    page.locator('.transfer-history-line').wait_for(state='attached',timeout=15000)
    assert not page.locator('#transfer-history-refresh').is_disabled()
    page.evaluate('transient=true')
    page.locator('#transfer-history-refresh').click()
    page.wait_for_function('attempts>=4')
    page.keyboard.press('Escape')
    page.wait_for_timeout(120)
    count=page.evaluate('attempts')
    page.wait_for_timeout(150)
    assert page.evaluate('attempts')==count


def test_throughput_waiting_response_pauses_when_tab_hidden(page):
    page.evaluate('''()=>{
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      const timer=window.setTimeout;window.attempts=0;
      window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeHistory=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=async()=>++attempts===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:historyData;
    }''')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.wait_for_function('typeof resumeHistory === "function"')
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));resumeHistory()")
    page.wait_for_timeout(100)
    assert page.evaluate('attempts')==1
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.locator('.transfer-history-line').wait_for(state='attached')
    assert page.evaluate('attempts')==2


def test_slow_previous_request_cannot_overwrite_reopened_history(page):
    page.evaluate('()=>{window.pending=[];window.api=path=>{calls.push(path);return new Promise(resolve=>pending.push(resolve))}}')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    assert page.locator('#transfer-history-refresh').is_disabled()
    page.keyboard.press('Escape')
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.evaluate('(data)=>pending[1](data)', history([(0,222)]))
    page.locator('.transfer-history-chart').wait_for()
    page.evaluate('(data)=>pending[0](data)', history([(0,999)]))
    assert '222 Mbps' in page.locator('#transfer-history-content').inner_text()
    assert '999 Mbps' not in page.locator('#transfer-history-content').inner_text()
    assert page.locator('#transfer-history-content').get_attribute('aria-busy') == 'false'


def test_refresh_keeps_chart_through_delays_and_failure(page):
    page.locator('[data-history="rate"] .transfer-history-trigger').click()
    page.locator('.transfer-history-line').wait_for()
    page.evaluate('''()=>{
      window.originalSetTimeout=window.setTimeout;window.savedTimers={};
      window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
        ?(savedTimers[ms]=fn,originalSetTimeout(()=>{},ms)) :originalSetTimeout(fn,ms,...args);
      window.api=()=>new Promise(resolve=>window.resolveHistory=resolve);
    }''')
    page.locator('#transfer-history-refresh').click()
    page.wait_for_function("typeof window.resolveHistory==='function'")
    assert page.locator('.transfer-history-line').count()==1
    page.evaluate('savedTimers[120000]()')
    assert 'continua carregando' in page.locator('#transfer-history-read-status').inner_text()
    page.evaluate('savedTimers[300000]()')
    assert 'ainda está pendente' in page.locator('#transfer-history-read-status').inner_text()
    page.evaluate('(data)=>resolveHistory(data)',history([(0,222)]))
    page.wait_for_function("document.querySelector('#transfer-history-content')?.textContent.includes('222 Mbps')")
    page.evaluate("()=>{window.api=async()=>{throw new Error('indisponível')}}")
    page.locator('#transfer-history-refresh').click()
    page.wait_for_function("document.querySelector('#transfer-history-read-status')?.textContent.includes('anterior preservado')")
    assert '222 Mbps' in page.locator('#transfer-history-content').inner_text()
