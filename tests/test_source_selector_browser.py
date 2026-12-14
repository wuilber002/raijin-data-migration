"""Real selector CSS/handlers with the production shared tooltip controller."""
import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def page():
    pw = pytest.importorskip('playwright.sync_api')
    shell = (ROOT / 'app/static/index.html').read_text()
    styles = '\n'.join(re.findall(r'<style[^>]*>(.*?)</style>', shell, re.S))
    markup = re.search(r'<div id="source-combobox".*?</div></div>', shell).group()
    with pw.sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page(viewport={'width': 1440, 'height': 900})
        page.route('**/*', lambda route: route.abort())
        page.set_content('<style>'+styles+'</style><section class="card"><div class="row source-actions">'+markup+
            '</div></section><div style="margin-top:400px"><button id="outside">Fora do seletor</button>'
            '<button id="other-help" title="Ajuda preservada">Outra ação</button></div>'
            '<header class="app-banner" style="height:78px;min-height:0;padding:0"></header>'
            '<footer id="operational-statusbar" class="operational-statusbar" style="height:64px;padding:0"></footer>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinSelectedProjectId='2';window.raijinLocale=()=> 'pt-BR';
          window.sourceListState='ready';window.selectedSource='34';window.selections=[];
          window.escape=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
          window.sources=[
            {id:34,migration_project_id:2,name:'varsvid-homolog-static',operational_status:'CONFIGURED',s3_transfer_endpoint_mode:'PRIVATE',aws_region_alignment:{ready:true}},
            {id:35,migration_project_id:2,name:'varstation-static',operational_status:'RESTORING',inventory_size_bytes:1024**4,s3_transfer_endpoint_mode:'PRIVATE',aws_region_alignment:{ready:true}},
            {id:99,migration_project_id:3,name:'Outra source',operational_status:'COMPLETED'}];
          $('#source-select').innerHTML=sources.map(s=>`<option value="${s.id}">${s.name}</option>`).join('');
          $('#source-select').value='34';
          window.selectSource=()=>{selectedSource=$('#source-select').value;selections.push(selectedSource);renderSourceCombobox()};
        }''')
        page.add_script_tag(content=shell[shell.index('function positionSourceCombobox()'):
                                          shell.index('function closeSourceCombobox()')])
        for name in ('sourceOperationalInfo', 'sourceStatusTag', 'sourceTransferModeTag', 'sourceSelectorTags',
            'sourceInventorySize', 'sourceDisplayName', 'closeSourceCombobox', 'projectScopedSources',
            'renderSourceCombobox', 'toggleSourceCombobox', 'chooseSource'):
            page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function '+name+'(')))
        page.add_script_tag(content=next(line for line in shell.splitlines() if "const combobox=$('#source-combobox')" in line))
        for line in shell.splitlines():
            if ('addEventListener' in line and 'scheduleSourceComboboxPosition' in line
                    or line.startswith('if(window.ResizeObserver){const sourceComboboxResizeObserver=')):
                page.add_script_tag(content=line)
        page.evaluate('renderSourceCombobox()')
        page.add_style_tag(content=(ROOT/'app/static/button-tooltips.css').read_text())
        page.add_script_tag(content=(ROOT/'app/static/button-tooltips.js').read_text())
        yield page
        browser.close()


@pytest.mark.parametrize('target', ['.source-select-option-title', '.source-status-tag', '.source-transfer-mode-tag', 'border'])
def test_text_tags_and_border_click_keep_list_open_until_explicit_close(page, target):
    trigger = page.locator('#source-select-trigger')
    if target == 'border': trigger.click(position={'x': 2, 'y': 2})
    else: trigger.locator(target).click()
    assert trigger.get_attribute('aria-expanded') == 'true'
    assert page.locator('#source-select-options').is_visible()
    assert page.locator('#source-select-options [role="option"]').count() == 2
    assert page.evaluate('selections') == []
    # Clicking the label again must close, not immediately reopen the list.
    trigger.locator('.source-select-option-title').click()
    assert trigger.get_attribute('aria-expanded') == 'false'
    assert not page.locator('#source-select-options').is_visible()


def test_selector_hover_and_focus_do_not_show_any_popup_and_preserve_other_action_help(page):
    trigger = page.locator('#source-select-trigger')
    trigger.hover(); trigger.focus()
    assert not page.locator('#raijin-button-tooltip').is_visible()
    assert trigger.get_attribute('title') in (None, '')
    assert not trigger.evaluate("el=>el.classList.contains('raijin-button-help')")
    assert trigger.get_attribute('aria-label') == 'Selecione uma origem: varsvid-homolog-static'
    trigger.click(position={'x': 2, 'y': 2})
    option = page.locator('#source-select-options [role="option"]').last
    option.hover(); option.focus()
    assert not page.locator('#raijin-button-tooltip').is_visible()
    assert option.locator('[title]:not([title=""])').count() == 0
    assert trigger.get_attribute('aria-describedby') is None
    page.locator('#other-help').hover()
    assert page.locator('#raijin-button-tooltip').is_visible()
    assert 'Ajuda preservada' in page.locator('#raijin-button-tooltip').inner_text()


def test_unknown_route_is_not_presented_as_public(page):
    page.evaluate("sources[0].s3_transfer_endpoint_mode='UNCONFIGURED';renderSourceCombobox()")
    tag = page.locator('#source-select-trigger .source-transfer-mode-tag')
    assert tag.inner_text().casefold() == 'rota s3 indisponível'
    assert 'source-transfer-public' not in tag.get_attribute('class')


def test_legacy_persisted_payload_without_alignment_does_not_claim_private_route(page):
    page.evaluate("delete sources[0].aws_region_alignment;renderSourceCombobox()")
    tag = page.locator('#source-select-trigger .source-transfer-mode-tag')
    assert tag.inner_text().casefold() == 'rota s3 indisponível'
    assert 'source-transfer-private' not in tag.get_attribute('class')


@pytest.mark.parametrize('width', [1440, 760])
def test_down_arrow_survives_tooltip_refresh_long_labels_and_render(page, width):
    page.set_viewport_size({'width': width, 'height': 900})
    page.evaluate("sources[0].name='source-'+ 'nome-muito-longo-'.repeat(30);renderSourceCombobox();RaijinButtonTooltips.refresh()")
    page.wait_for_timeout(30)  # Allow the production mutation observer to normalize.
    arrow = page.locator('#source-select-trigger').evaluate('''el=>{
      const style=getComputedStyle(el,'::after');
      return {content:style.content,display:style.display,shrink:style.flexShrink};
    }''')
    assert arrow['content'] not in ('none', 'normal', '""') and arrow['display'] != 'none'
    assert arrow['shrink'] == '0'
    assert page.locator('#source-select-trigger').evaluate('el=>el.scrollWidth<=el.clientWidth')
    assert not page.locator('#raijin-button-tooltip').is_visible()
    page.locator('#source-select-trigger .source-select-option-title').click()
    assert page.locator('#source-select-options').is_visible()


def test_choose_from_nested_label_outside_click_and_keyboard_keep_selection_contract(page):
    trigger = page.locator('#source-select-trigger')
    trigger.focus(); page.keyboard.press('Enter')
    assert page.locator('#source-select-options').is_visible()
    page.locator('#source-select-options [role="option"]').last.locator('.source-select-option-title').click()
    assert page.locator('#source-select').input_value() == '35'
    assert page.evaluate('selections') == ['35']
    assert trigger.get_attribute('aria-expanded') == 'false'
    trigger.focus(); page.keyboard.press('Space')
    assert page.locator('#source-select-options').is_visible()
    page.locator('#outside').click()
    assert trigger.get_attribute('aria-expanded') == 'false'
    assert not page.locator('#source-select-options').is_visible()


def test_language_and_legacy_title_refresh_never_restore_selector_popup(page):
    page.evaluate("window.raijinLocale=()=> 'en-US';renderSourceCombobox();document.dispatchEvent(new Event('raijin:language-changed'))")
    trigger = page.locator('#source-select-trigger')
    assert trigger.get_attribute('aria-label') == 'Select a source: varsvid-homolog-static'
    trigger.evaluate("el=>el.title='Legacy help that must not become a popup'")
    trigger.hover(); trigger.focus()
    assert not page.locator('#raijin-button-tooltip').is_visible()
    assert trigger.get_attribute('title') == ''
    trigger.locator('.source-transfer-mode-tag').click()
    assert page.locator('#source-select-options').is_visible()
    assert not page.locator('#raijin-button-tooltip').is_visible()


def test_no_active_project_keeps_all_sources_selectable_without_popup(page):
    page.evaluate("window.raijinSelectedProjectId='';renderSourceCombobox()")
    page.locator('#source-select-trigger .source-select-option-title').click()
    assert page.locator('#source-select-options').is_visible()
    assert page.locator('#source-select-options [role="option"]').count() == 3
    assert not page.locator('#raijin-button-tooltip').is_visible()


def long_list(page,top):
    page.evaluate('''top=>{
      sources=Array.from({length:40},(_,i)=>({id:100+i,migration_project_id:2,name:'source-'+i,
        operational_status:'CONFIGURED',s3_transfer_endpoint_mode:'PRIVATE'}));
      $('#source-select').innerHTML=sources.map(s=>`<option value="${s.id}">${s.name}</option>`).join('');
      const card=document.querySelector('section.card');
      card.style.cssText=`position:fixed;left:12px;top:${top};width:min(560px,calc(100vw - 24px));margin:0`;
      renderSourceCombobox();
    }''',top)


def assert_inside_visible_area(page):
    rect=page.locator('#source-select-options').bounding_box()
    header=page.locator('.app-banner').bounding_box()
    footer=page.locator('#operational-statusbar').bounding_box()
    assert rect and rect['height']<=300
    assert rect['y']>=header['y']+header['height']+7
    assert rect['y']+rect['height']<=footer['y']-7
    assert rect['x']>=0 and rect['x']+rect['width']<=page.viewport_size['width']
    return rect


@pytest.mark.parametrize('top,up',[('100px',False),('600px',True)])
def test_long_list_opens_on_available_side_and_last_item_is_clickable(page,top,up):
    long_list(page,top)
    page.locator('#source-select-trigger').click()
    options=page.locator('#source-select-options')
    assert options.evaluate("el=>el.classList.contains('opens-up')")==up
    assert options.evaluate('el=>el.scrollHeight>el.clientHeight')
    assert_inside_visible_area(page)
    last=options.get_by_role('option').last
    last.scroll_into_view_if_needed()
    last.locator('.source-select-option-title').click()
    assert page.locator('#source-select').input_value()=='139'
    assert page.evaluate('selections')==['139']
    assert not options.is_visible()


@pytest.mark.parametrize('width',[1440,360])
def test_short_viewport_clamps_height_without_hiding_last_option_behind_footer(page,width):
    page.set_viewport_size({'width':width,'height':420})
    long_list(page,'140px')
    page.locator('#source-select-trigger').click()
    assert assert_inside_visible_area(page)['height']<200
    last=page.locator('#source-select-options').get_by_role('option').last
    last.scroll_into_view_if_needed()
    last.click()
    assert page.locator('#source-select').input_value()=='139'


def test_open_list_repositions_on_resize_and_footer_growth_preserving_scroll(page):
    long_list(page,'calc(50vh - 22px)')
    page.locator('#source-select-trigger').click()
    options=page.locator('#source-select-options')
    assert not options.evaluate("el=>el.classList.contains('opens-up')")
    options.get_by_role('option').last.scroll_into_view_if_needed()
    page.set_viewport_size({'width':760,'height':500})
    page.wait_for_function("document.querySelector('#source-select-options').classList.contains('opens-up')")
    assert_inside_visible_area(page)
    page.locator('#operational-statusbar').evaluate("el=>el.style.height='180px'")
    page.wait_for_timeout(50)
    assert_inside_visible_area(page)
    # Periodic data renders must not send a user scrolling the list back to the beginning.
    options.get_by_role('option').last.scroll_into_view_if_needed()
    before=options.evaluate('el=>el.scrollTop')
    page.evaluate('renderSourceCombobox()')
    assert options.evaluate('el=>el.scrollTop')==pytest.approx(before,abs=1)
    options.get_by_role('option').last.click()
    assert page.locator('#source-select').input_value()=='139'


def test_scrolling_reanchors_list_and_closes_it_if_trigger_goes_behind_header(page):
    long_list(page,'300px')
    page.locator('section.card').evaluate("el=>{el.style.position='absolute';document.body.style.minHeight='2000px'}")
    page.locator('#source-select-trigger').click()
    before=page.locator('#source-select-options').bounding_box()
    page.evaluate('window.scrollBy(0,100)')
    page.wait_for_timeout(50)
    after=assert_inside_visible_area(page)
    assert after['y']<before['y']
    page.evaluate('window.scrollTo(0,500)')
    page.wait_for_function("document.querySelector('#source-select-options').classList.contains('hidden')")
    assert page.locator('#source-select-trigger').get_attribute('aria-expanded')=='false'
