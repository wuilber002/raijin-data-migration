import os
from pathlib import Path

import pytest


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
@pytest.mark.parametrize('viewport_width', [1100, 600])
def test_regional_table_reserves_readable_health_and_action_columns(viewport_width):
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text(encoding='utf-8')
    start = source.rfind('<style>', 0, source.index('#aws-connection-profile-modal .aws-connection-profile-regions table'))
    end = source.index('</style>', start)
    css = source[start + len('<style>'):end]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': viewport_width, 'height': 900})
        page.set_content('''<style>*{box-sizing:border-box} table{border-collapse:collapse} th,td{padding:8px}</style>
          <div id="aws-connection-profile-modal"><div class="aws-connection-profile-panel">
          <div class="aws-connection-profile-regions"><table><thead><tr>
          <th>Região</th><th>Bucket de controle</th><th>Endpoint S3</th><th>Saúde S3 / STS</th><th>Ativa</th><th>Ações</th>
          </tr></thead><tbody><tr><td>sa-east-1</td><td>s3-labo-prd-varstation-oracle-migration</td>
          <td>https://bucket.vpce-095c1db0ebd51cdd0-lq7qxvq7.s3.sa-east-1.vpce.amazonaws.com</td>
          <td>S3: TLS indisponível (TimeoutError) · 15/12/2026, 17:45:01<br>STS: TLS acessível · 15/12/2026, 17:45:01</td>
          <td>Sim</td><td><button>Editar</button><button>Testar rota</button></td></tr></tbody></table></div></div></div>''')
        page.add_style_tag(content=css)
        health = page.locator('tbody td:nth-child(4)').bounding_box()
        actions = page.locator('tbody td:nth-child(6)').bounding_box()
        button = page.get_by_role('button', name='Testar rota').bounding_box()
        assert health['width'] >= 200
        assert health['height'] < 180
        assert button['width'] < actions['width']
        assert page.locator('.aws-connection-profile-regions').evaluate(
            '(element) => element.scrollWidth > element.clientWidth') == (viewport_width == 600)
        browser.close()
