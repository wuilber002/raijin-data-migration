"""A fresh console document must never reuse a previous release's UI module."""
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest

from app import main
from app.console_assets import version_console_assets
from test_maintenance_http import http_runtime, client_for


def asset_urls(document):
    class Assets(HTMLParser):
        def __init__(self):
            super().__init__()
            self.urls = []

        def handle_starttag(self, tag, attrs):
            attrs = dict(attrs)
            url = attrs.get('src') if tag == 'script' else attrs.get('href') if tag == 'link' else None
            if url and url.startswith('/static/') and urlsplit(url).path.endswith(('.js', '.css')):
                self.urls.append(url)

    parser = Assets()
    parser.feed(document)
    return parser.urls


def test_every_console_module_and_stylesheet_tracks_the_installed_revision(monkeypatch):
    versions = []
    for revision in ('release-before', 'release-after'):
        monkeypatch.setattr(main, 'RAIJIN_BUILD_REVISION', revision)
        response = main.dashboard()
        assert response.headers['cache-control'] == 'no-store'
        urls = asset_urls(response.body.decode())
        assert any(urlsplit(url).path == '/static/wave-configurations.js' for url in urls)
        assert any(urlsplit(url).path == '/static/operational-shell.css' for url in urls)
        assert all(parse_qs(urlsplit(url).query).get('v') == [revision] for url in urls)
        versions.append(urls)
    assert {urlsplit(url).path for url in versions[0]} == {urlsplit(url).path for url in versions[1]}
    assert not set(versions[0]).intersection(versions[1])


def test_versioned_static_scripts_revalidate_instead_of_using_heuristic_cache(http_runtime):
    client = client_for('VIEWER')
    response = client.get('/static/wave-configurations.js?v=test-release')
    assert response.status_code == 200
    assert response.headers['cache-control'] == 'no-cache, must-revalidate'
    installed = Path(main.__file__).parent / 'static' / 'wave-configurations.js'
    assert response.content == installed.read_bytes()
    assert 'function resetDraft(' in response.text
    assert 'wave-config-save-pulse' in response.text
    cached = client.get('/static/wave-configurations.js?v=test-release',
        headers={'If-None-Match': response.headers['etag']})
    assert cached.status_code == 304
    assert cached.headers['cache-control'] == 'no-cache, must-revalidate'


def test_versioning_is_idempotent_safe_and_preserves_other_query_parameters():
    document = '''<script defer src="/static/a.js?lang=pt&amp;v=obsolete"></script>
      <link rel='stylesheet' href='/static/b.css?v=old'>
      <img src="/static/logo.svg"><a href="https://external.invalid/a.js">external</a>'''
    revision = 'build"<>&/ space'
    once = version_console_assets(document, revision)
    assert version_console_assets(once, revision) == once
    urls = asset_urls(once)
    assert len(urls) == 2
    assert parse_qs(urlsplit(urls[0]).query) == {'lang': ['pt'], 'v': [revision]}
    assert parse_qs(urlsplit(urls[1]).query) == {'v': [revision]}
    assert '<img src="/static/logo.svg">' in once
    assert 'https://external.invalid/a.js' in once
    assert revision not in once


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
def test_real_browser_with_warm_http_cache_fetches_the_installed_modal_revision(monkeypatch):
    """No Playwright routing: it disables the very HTTP cache being tested.

    Synthetic bundle markers isolate cache semantics; the actual module's
    cancellation and animated frames are exercised by the modal browser tests.
    """
    playwright = pytest.importorskip('playwright.sync_api')
    monkeypatch.setattr(main, 'RAIJIN_BUILD_REVISION', 'installed-release')
    installed_url = next(url for url in asset_urls(main.dashboard().body.decode())
        if urlsplit(url).path == '/static/wave-configurations.js')
    state = {'installed': False, 'versioned': False, 'requests': []}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            if urlsplit(self.path).path == '/':
                source = installed_url if state['versioned'] else '/static/wave-configurations.js'
                body = f'<script src="{source}"></script>'.encode()
                content_type, cache = 'text/html', 'no-store'
            elif urlsplit(self.path).path == '/static/wave-configurations.js':
                state['requests'].append(self.path)
                marker = 'installed' if state['installed'] else 'old-static-spinner-and-draft'
                body = f'window.modalBundle="{marker}";'.encode()
                # Reproduce a cache already populated BEFORE our headers fix.
                content_type, cache = 'text/javascript', 'public, max-age=31536000'
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', content_type)
            self.send_header('Cache-Control', cache)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with playwright.sync_playwright() as tool:
            browser = tool.chromium.launch(headless=True, args=['--no-sandbox'])
            try:
                page = browser.new_page()
                root = f'http://127.0.0.1:{server.server_port}/'
                page.goto(root + '?visit=before')
                assert page.evaluate('modalBundle') == 'old-static-spinner-and-draft'
                state['installed'] = True
                # Fresh no-store HTML alone still executes the OLD cached JS.
                page.goto(root + '?visit=old-unversioned-document')
                assert page.evaluate('modalBundle') == 'old-static-spinner-and-draft'
                assert state['requests'] == ['/static/wave-configurations.js']
                state['versioned'] = True
                page.goto(root + '?visit=installed-document')
                assert page.evaluate('modalBundle') == 'installed'
                assert state['requests'] == ['/static/wave-configurations.js', installed_url]
            finally:
                browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
