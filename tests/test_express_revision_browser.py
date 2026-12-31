from types import SimpleNamespace
import pytest
from test_import_pipeline_full_console_browser import console, http_runtime, pytestmark, m


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_p0_admin_edit_review_and_history(console):
    page, requests, errors, _, _ = console
    page.set_default_timeout(7500)
    with m.SessionLocal.begin() as db:
        db.get(m.RuntimeSettings, 1).continuous_transfer_drain_requested = False
    with m.SessionLocal() as db:
        request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role='ADMIN')))
        m.create_dynamic_waves(34, m.DynamicWaveCreate(restore_days=3, restore_tier='BULK',
            pipeline_priority=0, express_scope='SOURCE', approved_destination='target'),db,request)
    page.click('#wave-configurations-refresh')
    page.click('[data-revision="edit"]')
    page.fill('#p0-edit-extensions','*.bam\n*.vcf')
    page.check('#p0-edit-order')
    page.check('#p0-edit-auto')
    page.wait_for_function("document.querySelector('#p0-edit-next').textContent.includes('America/Sao_Paulo')")
    page.click('#p0-edit button[type=submit]')
    page.wait_for_selector('#p0-revision-results table')
    assert page.is_disabled('#p0-revision-save')
    page.check('#p0-revision-consent')
    page.check('#p0-edit-case')
    assert not page.is_checked('#p0-revision-consent')
    page.click('#p0-edit button[type=submit]')
    page.wait_for_selector('#p0-revision-results table')
    page.evaluate("setLanguage('en')")
    assert 'After' in page.inner_text('#p0-revision-results')
    page.check('#p0-revision-consent')
    page.click('#p0-revision-save')
    page.wait_for_selector('#p0-revisions',state='hidden')
    page.wait_for_function("!document.getElementById('wave-configurations-refresh').disabled")
    page.click('[data-revision="history"]')
    page.click('#p0-revision-results summary')
    assert '*.vcf' in page.inner_text('#p0-revision-results')
    assert 'Applied' in page.inner_text('#p0-revision-results')
    assert not errors
