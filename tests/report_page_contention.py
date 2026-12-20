"""Exercise the viewer's real cursor under PostgreSQL admission pressure."""
from sqlalchemy.orm import Session

from app import console_read_admission as admission


async def resume_page(client, engine, path, params):
    assert engine.dialect.name == 'postgresql'
    query = dict(params, managed_read='true')
    with Session(engine) as first, Session(engine) as second:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        pending = await client.get(path, params=query)
        assert pending.status_code == 202, pending.text[:200]
        assert pending.headers['cache-control'] == 'no-store'
        assert pending.headers['retry-after'] == '5'
        assert pending.json() == {'raijin_async_read': {'state': 'WAITING', 'retry_after_seconds': 5}}
        first.rollback()
        resumed = await client.get(path, params=query)
        assert resumed.status_code == 200, resumed.text[:200]
        # One slot is still occupied. The request must have released the other.
        assert admission.try_admit(first, 'operations', 1)
        return resumed


async def check_reason_browser(client, engine, first, expected):
    """Real UI and authenticated ASGI app; only the network hop is intercepted."""
    from pathlib import Path
    from playwright.async_api import async_playwright

    results = []

    async def dispatch(route):
        if route.request.url == 'http://testserver/':
            await route.fulfill(content_type='text/html', body=(
                '<div id="wave-report-modal"><div id="wave-report-content">'
                '<section class="restore-diagnosis"><table><tbody></tbody></table></section></div></div>'))
            return
        response = await client.get(route.request.url)
        results.append((route.request.url, response.status_code))
        await route.fulfill(status=response.status_code, content_type='application/json', body=response.content,
                            headers={'X-Raijin-Async-State': response.headers.get('X-Raijin-Async-State', '')})

    async with async_playwright() as runner:
        browser = await runner.chromium.launch(headless=True)
        try:
            page = await browser.new_page()
            await page.route('**/*', dispatch)
            await page.goto('http://testserver/')
            await page.evaluate("""() => {
              window.projectScopedPath=path=>path; window.showProjectionReadInfo=()=>{};
              window.API_READ_CACHE_MS=5000; window.apiReadCache=new Map();
            }""")
            shell = Path('app/static/index.html').read_text()
            await page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
            for asset in ('console-panel-reads.js', 'wave-report-reason-pages.js'):
                await page.add_script_tag(content=Path('app/static', asset).read_text())
            await page.evaluate("""data => {
              document.querySelector('tbody').append(RaijinWaveReportReasonPages.reasonRows(data.restore_diagnosis.reasons));
              RaijinWaveReportReasonPages.attach(data);
            }""", {'wave_id': 1, 'restore_diagnosis': first['diagnosis']})
            rows = page.locator('tbody tr')
            before = await rows.all_inner_texts()
            assert len(before) == 2 and not results
            with Session(engine) as one, Session(engine) as two:
                assert admission.try_admit(one, 'operations', 1)
                assert admission.try_admit(two, 'operations', 2)
                button = page.get_by_role('button', name='Próxima página de motivos')
                async with page.expect_response(lambda r: r.status == 202, timeout=10000):
                    await button.click()
                assert await button.is_disabled() and await rows.all_inner_texts() == before
                one.rollback()
                await page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')",
                                             timeout=15000)
                assert [code for _, code in results] == [202, 200]
                assert results[0][0] == results[1][0] and 'managed_read=true' in results[0][0]
                assert await rows.locator('td:nth-child(4)').all_text_contents() == [row['message'] for row in expected]
        finally:
            await browser.close()
