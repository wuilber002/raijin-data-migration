import csv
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
