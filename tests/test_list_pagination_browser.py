"""Exercise the reusable pagination controls independently of their data source."""
import os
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
