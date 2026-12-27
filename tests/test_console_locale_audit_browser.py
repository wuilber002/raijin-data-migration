"""Exercise the real shell and translation runtime without loading production data."""
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from test_restore_monitor_browser import install_popup
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
STATIC = Path('app/static')


@pytest.fixture
def shell(browser):
    page = browser.new_page()
    page.set_default_timeout(5000)
    html = (STATIC / 'index.html').read_text()
    markup = re.sub(r'<script\b[^>]*>.*?</script>', '', html, flags=re.S)
    assets = ('vendor/i18next-26.0.0.min.js', 'vendor/i18next-http-backend-3.0.2.min.js', 'i18n.js')
    scripts = ''.join(f'<script defer src="/static/{name}"></script>' for name in assets)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))

    def route(request):
        path = urlsplit(request.request.url).path
        if path == '/':
            return request.fulfill(body=markup.replace('</head>', scripts+'</head>'), content_type='text/html')
        if path.startswith('/static/') and Path('app'+path).is_file():
            return request.fulfill(path=Path('app'+path))
        request.abort()

    page.route('**/*', route)
    page.goto('https://console.test/')
    page.evaluate('raijinI18nReady')
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function escape(')))
    install_popup(page)
    yield page
    page.close()
    assert not errors


def test_header_status_and_queue_switch_retains_search_and_open_help(shell):
    page = shell
    page.evaluate("""()=>{
      document.querySelector('#view-queue').classList.add('active');
      document.querySelector('#discovery-queue-job-id').value='104';
    }""")
    help_icon = page.locator('#view-dashboard h2 .help[data-help*="Sinais locais"]')
    help_icon.focus()
    tooltip = page.locator('#raijin-context-tooltip')
    for locale, settings, search, active, help_text, restore in [
        ('en', 'Open settings menu', 'Find job #', 'Active operations', 'Local platform indicators',
         'Restores and transfers run independently'),
        ('pt', 'Abrir menu de configurações', 'Localizar job #', 'Operações em andamento',
         'Sinais locais da plataforma', 'Restore e transferência são operações independentes'),
    ]:
        page.evaluate('locale=>setLanguage(locale)', locale)
        assert page.locator('#settings-menu-trigger').get_attribute('aria-label') == settings
        assert page.locator('label[for=discovery-queue-job-id]').text_content() == search
        assert page.locator('#discovery-queue-job-id').input_value() == '104'
        assert active in page.locator('#view-queue').text_content()
        assert tooltip.is_visible() and help_text in tooltip.inner_text()
        assert page.locator(f'#view-queue [data-help*="{restore}"]').count()==1
