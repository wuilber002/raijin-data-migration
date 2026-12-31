import csv
import pytest
import json
from test_import_pipeline_full_console_browser import console, http_runtime, pytestmark, m


def test_prefix_atomic_import_and_mode_changes(console):
    page, requests, errors, _, _ = console
    table = page.locator('#wave-configurations-list table').bounding_box()
    new = page.locator('#wave-configuration-new').bounding_box()
    refresh = page.locator('#wave-configurations-refresh').bounding_box()
    assert table['y'] + table['height'] <= new['y'] == refresh['y']
    assert new['x'] + new['width'] <= refresh['x']
    assert new['y'] + new['height'] <= page.locator('#wave-creation-card').bounding_box()['y']
    assert page.is_hidden('#wave-creation-readiness')
    assert page.is_visible('#pipeline-filename')
    assert page.locator('#pipeline-filename').bounding_box()['width'] > 650
    assert page.is_disabled('#wave-create-submit')
    page.uncheck('#pipeline-filter-enabled')
    page.check('#pipeline-filter-enabled')
    assert page.locator('#pipeline-filter-type option:checked').inner_text() == 'Selecione o filtro'
    assert page.is_hidden('#wave-creation-readiness')
    assert page.is_disabled('#wave-create-submit')
    page.select_option('#pipeline-filter-type','prefixes')
    assert page.is_hidden('#wave-creation-readiness')
    assert 'Adicione pelo menos um prefixo' in page.inner_text('#pipeline-list')
    assert page.locator('#pipeline-list').bounding_box()['height'] >= 190
    assert page.locator('#pipeline-key').bounding_box()['width'] > 600
    assert page.is_disabled('#wave-create-submit')
    page.fill('#pipeline-key','next-00')
    page.wait_for_function("document.querySelector('#pipeline-options option')", timeout=7000)
    page.press('#pipeline-key','Enter')
    page.wait_for_function("document.querySelector('#pipeline-list').innerText.includes('next-00')")
    assert page.is_enabled('#wave-create-submit')
    assert 'Adicione pelo menos um prefixo' not in page.inner_text('#pipeline-list')
    def upload(text):
        page.set_input_files('#pipeline-file',dict(name='prefixes.txt',mimeType='text/plain',buffer=text.encode()))
    before = page.locator('#pipeline-list').bounding_box()
    upload('s3://test-source/next-0001\ns3://test-source/next-01\ns3://other/test\n')
    result = page.locator('#pipeline-result')
    export = result.get_by_text('Exportar rejeições CSV')
    export.wait_for()
    assert result.inner_text().startswith('Informados: 3\nVálidos: 1\nRejeitados: 2')
    assert 'Nenhum prefixo adicionado.' in result.inner_text()
    assert not result.locator('li').count()
    with page.expect_download() as downloaded:
        export.click()
    with downloaded.value.path().open(encoding='utf-8-sig', newline='') as stream:
        rejected = list(csv.DictReader(stream, delimiter=';'))
    assert [(r['Linha'],r['Prefixo']) for r in rejected] == [
        ('1','s3://test-source/next-0001'), ('3','s3://other/test')]
    for row in rejected:
        assert row['Motivo'] and row['Motivo'] not in result.text_content()
        assert row['Prefixo'] not in result.text_content()
    assert rejected[0]['Motivo'] == 'Sobreposição: s3://test-source/next-00 (lista atual).'
    writes = sum(r['path'].endswith('/prefix-validation') for r in requests)
    page.evaluate("setLanguage('en')")
    with page.expect_download() as translated:
        result.get_by_text('Export rejections as CSV').click()
    assert translated.value.suggested_filename == 'rejected-prefixes.csv'
    with translated.value.path().open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream, delimiter=';'))
    assert [r['Reason'] for r in rows] == [
        'Overlap: s3://test-source/next-00 (current list).', 'Bucket does not match the source.']
    assert [r['Prefix'] for r in rows] == [r['Prefixo'] for r in rejected]
    page.set_input_files('#pipeline-file', dict(name='bad.txt', mimeType='text/plain', buffer=b'\xff'))
    result.get_by_text('Invalid UTF-8 encoding. No prefixes added.').wait_for()
    page.evaluate("setLanguage('pt')")
    result.get_by_text('Codificação UTF-8 inválida. Nenhum prefixo adicionado.').wait_for()
    assert sum(r['path'].endswith('/prefix-validation') for r in requests) == writes
    upload('# comment only')
    result.get_by_text('Informe prefixos. Limite de 2000 por configuração.').wait_for()
    page.evaluate("setLanguage('en')")
    result.get_by_text('Enter at least one prefix. Maximum: 2000 per configuration.').wait_for()
    page.evaluate("setLanguage('pt')")
    assert page.locator('#pipeline-list button').count()==1
    batch = 's3://test-source/next-01\ns3://test-source/next-02'
    upload(batch)
    result.get_by_text('Adicionar', exact=True).wait_for()
    assert page.is_hidden('#wave-creation-readiness')
    assert result.inner_text().startswith('Informados: 2\nVálidos: 2\nRejeitados: 0')
    assert result.bounding_box()['x'] + result.bounding_box()['width'] <= before['x']
    assert page.locator('#pipeline-list').bounding_box() == before
    result.get_by_text('Cancelar', exact=True).click()
    assert page.locator('#pipeline-list button').count()==1
    assert page.is_enabled('#wave-create-submit')
    upload(batch)
    page.locator('#pipeline-result button').last.wait_for()
    assert page.is_disabled('#wave-create-submit')
    page.locator('#pipeline-result button').last.click()
    assert page.locator('#pipeline-list button').count()==3
    page.uncheck('#pipeline-filter-enabled')
    assert page.is_disabled('#pipeline-filter-type')
    assert not page.is_visible('#pipeline-list')
    assert page.is_enabled('#wave-create-submit')
    assert not errors


@pytest.mark.parametrize("console", ["ADMIN"], indirect=True)
def test_express_schedule_layout(console, tmp_path):
    page, _, errors, _, _ = console
    page.select_option('#pipeline-filter-type', 'extensions')
    page.select_option('#import-pipeline-priority', '0')
    page.fill('#pipeline-suffixes', '*.bam')
    page.click('#suffix-add')
    page.check('#p0-auto-enable')
    page.wait_for_selector('#p0-next li:nth-child(3)')
    assert page.is_hidden('#wave-creation-readiness')
    assert page.is_disabled('#wave-create-submit')
    for language in ('pt', 'en'):
        page.evaluate('lang=>setLanguage(lang)', language)
        for width in (1060, 900, 390):
            page.set_viewport_size(dict(width=width, height=940))
            panel = page.locator('#wave-configurations-modal .modal-panel')
            page.locator('#p0-consent').scroll_into_view_if_needed()
            panel.screenshot(path=str(tmp_path / f'pipeline-{language}-{width}.png'))
            for selector in ('#dynamic-wave-form', '#pipeline-filter', '#p0-auto-policy'):
                assert page.locator(selector).evaluate('e=>e.scrollWidth<=e.clientWidth+1'), (selector, width)
            if width == 1060:
                def rect(selector):
                    return page.locator(selector).bounding_box()
                assert abs(rect('#pipeline-filter-type')['y']-rect('#pipeline-key')['y']) < 2
                assert abs(rect('#suffix-list')['y']+rect('#suffix-list')['height']-
                           rect('#pipeline-list')['y']-rect('#pipeline-list')['height']) < 2
    assert not errors


@pytest.mark.parametrize("console", ["ADMIN"], indirect=True)
def test_schedule_requires_explicit_consent(console):
    page, requests, errors, _, _ = console
    page.uncheck('#pipeline-filter-enabled')
    page.select_option('#import-pipeline-priority','0')
    page.check('#p0-auto-enable')
    assert page.is_disabled('#wave-create-submit')
    page.wait_for_selector('#p0-next li:nth-child(3)', timeout=6000)
    page.check('#p0-consent')
    assert page.evaluate('pipelineFilter.schedule()') == dict(cron='0 3 * * *',
        zone='America/Sao_Paulo', authorize_future_restores=True)
    page.select_option('#p0-cron select[name=hour]','*/6')
    assert not page.is_checked('#p0-consent')
    page.select_option('#p0-cron select[name=weekday]','3')
    page.wait_for_selector('#p0-next li:nth-child(3)', timeout=6000)
    page.evaluate("setLanguage('en')")
    assert 'Next runs' in page.inner_text('#p0-next')
    page.check('#p0-consent')
    assert page.evaluate('pipelineFilter.schedule()') == dict(cron='0 */6 * * 3',
        zone='America/Sao_Paulo', authorize_future_restores=True)
    page.select_option('#import-pipeline-priority','source')
    assert page.is_hidden('#p0-auto')
    assert not page.evaluate('pipelineFilter.schedule()')
    assert not errors


def test_extensions_require_valid_patterns_and_allow_optional_prefixes(console):
    page, requests, errors, _, _ = console
    page.select_option('#pipeline-filter-type','extensions')
    assert page.is_disabled('#wave-create-submit')
    page.fill('#pipeline-suffixes','*.bam')
    page.click('#suffix-add')
    page.fill('#pipeline-suffixes','*.BAM')
    page.press('#pipeline-suffixes','Enter')
    assert page.is_disabled('#wave-create-submit')
    page.check('#pipeline-case')
    page.check('#pipeline-ordered')
    assert page.is_enabled('#wave-create-submit')
    assert page.evaluate('pipelineFilter.extensions()') == dict(
        extensions=['*.bam','*.BAM'],case_sensitive=True,extension_priority=True)
    assert not page.evaluate('pipelineFilter.prefixes()')
    page.click('#suffix-list > div:first-child button:nth-of-type(2)')
    assert page.evaluate('pipelineFilter.extensions().extensions') == ['*.BAM','*.bam']
    page.click('#suffix-list > div:first-child button:last-child')
    assert page.evaluate('pipelineFilter.extensions().extensions') == ['*.bam']
    page.select_option('#pipeline-filter-type','prefixes')
    assert page.is_disabled('#wave-create-submit')
    assert not page.evaluate('pipelineFilter.extensions()')
    assert not errors


def test_save_only_confirmed_prefixes(console):
    page, requests, errors, _, _ = console
    page.fill('#dynamic-restore-days','5')
    page.select_option('#pipeline-filter-type','prefixes')
    page.fill('#pipeline-key','next-00')
    page.click('#pipeline-add')
    page.wait_for_function("document.querySelector('#pipeline-list button')")
    page.click('#wave-create-submit')
    page.click('#confirm-modal-submit')
    page.wait_for_function("document.querySelector('#wave-creation-card').classList.contains('hidden')")
    post, = [r for r in requests if r['path'].endswith('/waves/dynamic')]
    assert post['status'] == 201
    payload=json.loads(post['body'])
    assert payload['prefixes']==['s3://test-source/next-00'] and payload['restore_days']==5
    with m.SessionLocal() as db:
        run=db.query(m.DynamicPipelineRun).order_by(m.DynamicPipelineRun.id.desc()).first()
        assert run.status=='QUEUED'
        assert m.pipeline_remaining_object_count(db,run)==100
    assert not errors


def test_migrations_help_and_prefix_summary_switch_language_without_losing_draft(console):
    page, requests, errors, _, _ = console
    page.select_option('#pipeline-filter-type', 'prefixes')
    modal = page.locator('#wave-configurations-modal')
    help_icon = modal.locator('.help[data-help]').first
    help_icon.focus()
    popup = page.locator('#raijin-context-tooltip')
    assert 'Imports contínuos compartilham' in popup.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Continuous imports share' in popup.inner_text()
    assert modal.get_by_role('heading', name='Configure wave').is_visible()
    method = modal.locator('#wave-creation-method')
    assert not method.get_attribute('title')
    method.focus()
    assert 'Choose how waves will be created' in popup.inner_text()
    page.locator('#pipeline-file').set_input_files(dict(
        name='prefixes.txt', mimeType='text/plain', buffer=b's3://test-source/next-01\n'))
    result = modal.locator('#pipeline-result')
    result.get_by_text('Submitted: 1').wait_for()
    writes = len([r for r in requests if r['path'].endswith('/prefix-validation')])
    page.evaluate("setLanguage('pt')")
    result.get_by_text('Informados: 1').wait_for()
    assert modal.locator('#pipeline-filter-type').input_value() == 'prefixes'
    assert len([r for r in requests if r['path'].endswith('/prefix-validation')]) == writes
    assert not errors
