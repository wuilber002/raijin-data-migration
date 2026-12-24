"""Exercise the reusable pagination controls independently of their data source."""
import os
import re
from pathlib import Path

import pytest
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
STATIC = Path(__file__).resolve().parents[1] / 'app/static'


def test_cursor_navigation_leaves_rows_in_place_until_async_commit(browser):
    page = browser.new_page()
    page.set_content('<main><div id="rows">First set of rows</div></main>')
    page.add_style_tag(path=STATIC / 'list-pagination.css')
    page.add_script_tag(path=STATIC / 'list-pagination.js')
    page.evaluate("""() => {
      window.raijinLocale = () => 'en-US';
      const rows = document.querySelector('#rows');
      window.pager = RaijinListPagination.mount(rows, {onRequest: number => new Promise(resolve => {
        window.commit = () => {
          rows.textContent = 'Second set of rows';
          resolve({number, hasNext:false});
        };
      })});
      pager.update({number:1, hasNext:true});
    }""")
    nav = page.get_by_role('navigation', name='Pagination')
    assert nav.is_visible()
    rows = page.locator('#rows')
    height = rows.bounding_box()['height']
    counter = nav.locator('.raijin-page-number')
    geometry = nav.bounding_box()
    center = counter.bounding_box()
    assert abs(geometry['x'] + geometry['width']/2 - center['x'] - center['width']/2) < 2
    assert nav.get_by_role('button', name='First page').count() == 0
    assert nav.get_by_role('button', name='Last page').count() == 0
    next_page = nav.get_by_role('button', name='Next page')
    assert next_page.get_attribute('title') is None
    next_page.click()
    assert rows.get_attribute('aria-busy') == 'true'
    assert rows.inner_text() == 'First set of rows'
    assert counter.inner_text() == 'Page 1'
    assert next_page.is_disabled()
    page.evaluate('commit()')
    assert rows.inner_text() == 'Second set of rows'
    assert rows.bounding_box()['height'] == height
    assert counter.inner_text() == 'Page 2'
    assert nav.get_by_role('button', name='Previous page').is_enabled()
    assert next_page.is_disabled()
    page.evaluate("raijinLocale=()=>'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    localized_nav = page.get_by_role('navigation', name='Paginação')
    assert localized_nav.locator('.raijin-page-number').inner_text() == 'Página 2'
    assert localized_nav.get_by_role('button', name='Página anterior').is_enabled()
    page.close()


def test_outline_controls_are_compact_and_wide_tables_fit_vertically(browser):
    page = browser.new_page(viewport={'width': 380, 'height': 400})
    shell = (STATIC / 'index.html').read_text()
    page.set_content('<main style="font-size:16px"><div id="list"><table style="min-width:650px"><tbody>'
                     + '<tr style="height:55px"><td>File</td></tr>' * 10 + '</tbody></table></div></main>')
    page.add_style_tag(content='\n'.join(re.findall(r'<style[^>]*>(.*?)</style>', shell, flags=re.S)))
    page.add_style_tag(path=STATIC / 'list-pagination.css')
    page.add_script_tag(path=STATIC / 'list-pagination.js')
    page.evaluate("RaijinListPagination.mount(document.querySelector('#list')).update({number:2,pages:3})")
    viewport = page.locator('#list')
    assert viewport.evaluate('node=>node.clientHeight >= 550 && node.scrollHeight <= node.clientHeight')
    assert viewport.evaluate('node=>node.scrollWidth > node.clientWidth')
    size = float(page.locator('.raijin-page-number').evaluate("node=>parseFloat(getComputedStyle(node).fontSize)"))
    buttons = page.locator('.raijin-list-pagination [data-page-action]')
    assert buttons.count() == 4
    for button in buttons.all():
        assert abs(button.bounding_box()['height'] - 1.2 * size) < 1
        assert button.locator('svg[stroke="currentColor"][aria-hidden="true"] path').count() == 1
        assert button.get_attribute('aria-label')
    page.close()


def test_height_packing_preserves_anchor_and_never_loses_rows(browser):
    page = browser.new_page(viewport={'width': 900, 'height': 600})
    page.set_content('''<style>#list{--raijin-page-height:180px}
      table{border-collapse:collapse}td,th{line-height:20px;padding:0;overflow-wrap:anywhere}
      #list td{height:20px}</style>
      <div id="list"><table><thead><tr><th>Files</th></tr></thead><tbody></tbody></table></div>''')
    page.add_style_tag(path=STATIC / 'list-pagination.css')
    page.add_script_tag(path=STATIC / 'list-pagination.js')
    page.evaluate("""() => {
      window.items = Array.from({length: 24}, (_, id) => ({id, text:id < 8 ? 'short' : 'long '.repeat(32)}));
      window.pager = RaijinListPagination.mountHeight(document.querySelector('#list'), {
        getKey: item=>item.id,
        renderRow(item) {
          const row = document.createElement('tr');
          row.dataset.id = item.id; row.insertCell().textContent = item.text;
          return row;
        }
      });
      pager.set(items);
    }""")
    rows = page.locator('tbody tr')
    first_count = rows.count()
    next_page = page.get_by_role('button', name='Próxima página')
    next_page.click()
    anchor = rows.first.get_attribute('data-id')
    height = page.locator('#list').bounding_box()['height']
    page.set_viewport_size({'width': 350, 'height': 600})
    page.wait_for_function(f'''document.querySelector("tbody tr[data-id='{anchor}']") &&
      document.querySelector("tbody").rows.length < {first_count}''')
    assert page.locator('#list').bounding_box()['height'] == height
    page.get_by_role('button', name='Primeira página').click()
    seen = []
    while True:
        assert page.locator('#list').evaluate('node=>node.scrollHeight<=node.clientHeight')
        seen.extend(rows.evaluate_all('nodes=>nodes.map(row=>Number(row.dataset.id))'))
        if next_page.is_disabled():
            break
        next_page.click()
    assert seen == list(range(24))
    page.evaluate("pager.set([{id:0,text:'long '.repeat(300)},{id:1,text:'short'}], {reset:true})")
    assert rows.count() == 1
    assert page.locator('#list').evaluate("node=>getComputedStyle(node).overflowY==='auto'")
    assert page.locator('#list').bounding_box()['height'] == height
    next_page.click()
    assert rows.first.get_attribute('data-id') == '1'
    assert page.locator('#list').evaluate('node=>node.scrollHeight<=node.clientHeight')
    page.close()
