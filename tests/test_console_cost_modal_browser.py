"""Financial dialog versions, race cancellation and non-disruptive refresh."""

import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': 1280, 'height': 900})
        page.set_content('<div id="wave-cost-modal" class="hidden"><h2 id="wave-cost-title"></h2>'
            '<div id="wave-cost-content"></div></div>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';window.duration=String;
          window.openModal=selector=>$(selector).classList.remove('hidden');
          window.closeModal=selector=>$(selector).classList.add('hidden');
          window.renders=0;window.calls=0;window.say=()=>{throw Error('Unexpected toast')};
          window.data={wave_id:64,totals:{one_time:12},read_model:{version:7,availability:'AVAILABLE',computed_at:'2026-12-03T00:00:00Z'}};
          window.api=async()=>{calls++;return data};
          window.selection=id=>({path:`/api/waves/${id}/cost-estimate`,title:`Wave #${id}`,render:d=>{
            renders++;$('#wave-cost-content').innerHTML=`<button>Value ${d.totals.one_time}</button>`;
          }});
        }''')
        page.add_script_tag(content=Path('app/static/console-cost-modal.js').read_text())
        yield page
        browser.close()


def test_cost_dialog_retains_last_data_and_focus_with_one_inline_message_and_no_sse_reads(page):
    page.evaluate('RaijinCostModal.load(selection(64))')
    assert 'Versão 7' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#wave-cost-content').bounding_box()['y'] >= (
        page.locator('#cost-read-info').bounding_box()['y']+page.locator('#cost-read-info').bounding_box()['height'])
    page.locator('#wave-cost-content button').evaluate("node=>node.dataset.sentinel='kept'")
    page.locator('#wave-cost-content button').focus()
    page.evaluate('RaijinCostModal.load(selection(64))')
    assert page.evaluate('renders') == 1
    assert page.locator('#wave-cost-content button:focus[data-sentinel=kept]').count() == 1
    page.evaluate('''() => {
      for(let i=0;i<10;i++)RaijinCostModal.publication({family:'wave-cost',wave_id:64,version:8});
    }''')
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#cost-read-info').count() == 1 and page.evaluate('calls') == 2
    page.evaluate("api=async()=>{calls++;throw Error('Preparing persisted information')};RaijinCostModal.load(selection(64))")
    assert 'Atualização indisponível' in page.locator('#cost-read-info').inner_text()
    assert page.locator('#wave-cost-content button[data-sentinel=kept]').inner_text() == 'Value 12'
    page.evaluate("api=async()=>({...data,read_model:{...data.read_model,availability:'STALE'}})")
    page.locator('#cost-read-info button').click()
    assert 'Dados desatualizados' in page.locator('#cost-read-info').inner_text()
    assert page.evaluate('renders') == 1


def test_cost_dialog_serializes_reads_and_rejects_late_results_for_another_wave_or_closed_modal(page):
    page.evaluate('''() => {
      window.requests=[];api=(path,options)=>new Promise(resolve=>requests.push({path,signal:options.signal,resolve}));
      window.first=RaijinCostModal.load(selection(64));window.same=RaijinCostModal.load(selection(64));
    }''')
    assert page.evaluate('first===same')
    page.evaluate('() => {window.second=RaijinCostModal.load(selection(65))}')
    assert page.evaluate('requests[0].signal.aborted')
    page.evaluate('requests[1].resolve({...data,wave_id:65});second')
    page.evaluate('requests[0].resolve({...data,totals:{one_time:999}});first')
    assert page.locator('#wave-cost-title').inner_text() == 'Wave #65'
    assert page.locator('#wave-cost-content button').inner_text() == 'Value 12'
    page.evaluate('''() => {
      window.third=RaijinCostModal.load(selection(66));
      closeModal('#wave-cost-modal');
    }''')
    page.wait_for_function('requests[2].signal.aborted')
    page.evaluate('requests[2].resolve(data);third')
    assert page.locator('#wave-cost-modal').evaluate("node=>node.classList.contains('hidden')")
    assert page.locator('#wave-cost-content button').count() == 0


def test_missing_cost_is_preparing_not_zero_and_project_switch_cancels_it(page):
    page.evaluate("api=async()=>{throw Error('Preparando informações persistidas')};RaijinCostModal.load(selection(64))")
    assert page.locator('#wave-cost-content').inner_text() == 'Estimativa ainda indisponível.'
    assert 'Versão' not in page.locator('#cost-read-info').inner_text()
    page.evaluate("document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert page.locator('#wave-cost-modal').evaluate("node=>node.classList.contains('hidden')")
    assert page.locator('#cost-read-info').count() == 0


def test_cost_publication_routing_preserves_dialog_without_reloading_other_panels(page):
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
    page.evaluate('RaijinCostModal.load(selection(64))')
    page.evaluate('''() => {
      window.apiReadCache=new Map();
      return RaijinPublicationRefresh.refresh([
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-cost',wave_id:65,source_id:1,migration_project_id:2,version:9},
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-cost',wave_id:64,source_id:1,migration_project_id:2,version:8}
      ],{view:'queue',projectId:'2',sourceId:'1'});
    }''')
    assert page.evaluate('calls') == 1
    assert 'mais recente' in page.locator('#cost-read-info').inner_text()
