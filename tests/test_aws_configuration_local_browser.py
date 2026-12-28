"""Real display entry point: local metadata is not a live credential check."""
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def install(page, locale, status, stamp='2026-12-01T10:11:12Z'):
    page.evaluate('''([locale,status,stamp])=>{
      document.body.innerHTML='<div id="aws-connection-configuration-modal" class="hidden"><h2 id="aws-connection-configuration-title"></h2><div id="aws-connection-configuration-content"></div></div>';
      window.raijinLocale=()=>locale;
      window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.data={id:7,label:'Local example',aws_account_id:'123456789012',default_region:'us-east-1',
        control_bucket:'example-control',migration_role_arn:'migration-role',batch_operations_role_arn:'batch-role',
        regions:[{aws_region:'sa-east-1',active:true,control_bucket:'regional-control',access_mode:'PUBLIC'}],
        private_endpoint:{s3_endpoint_url:'https://s3.example.invalid',s3_addressing_style:'path',
          sts_endpoint_url:'https://sts.example.invalid',s3control_endpoint_url:'https://s3control.example.invalid',tls_ca_bundle_path:'/config/ca.pem'},
        redacted_fields:['access_key_id','secret_access_key'],configuration_origin:'LOCAL_REGISTRY',
        secret_metadata:{status,refreshed_at:stamp}};
      window.api=async(path,options)=>{calls.push({path,method:options?.method||'GET'});return data};
    }''', [locale, status, stamp])
    source = Path('app/static/index.html').read_text()
    start = source.index('function awsConnectionConfigurationNotice(')
    end = source.index('let awsTemplateSession=', start)
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=source[start:end])


def test_configuration_deduplicates_and_discards_late_results(page):
    install(page, 'pt-BR', 'UNKNOWN')
    page.evaluate("""()=>{
      window.api=(path,{signal})=>new Promise(resolve=>calls.push({path,signal,resolve}));
      void viewAwsConnectionConfiguration(7);
      void viewAwsConnectionConfiguration('7');
    }""")
    page.wait_for_function('calls.length===1')
    content=page.locator('#aws-connection-configuration-content')
    assert content.is_visible() and 'Carregando' in content.inner_text()
    page.evaluate('()=>{void viewAwsConnectionConfiguration(8)}')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].signal.aborted')
    page.evaluate("calls[1].resolve({...data,id:8,label:'Second'})")
    page.wait_for_function("document.querySelector('h2').textContent.includes('Second')")
    page.evaluate("calls[0].resolve(data)")
    page.evaluate('()=>{void viewAwsConnectionConfiguration(8)}')
    page.wait_for_function('calls.length===3')
    page.evaluate('calls[2].resolve(data)')
    page.wait_for_function("document.body.innerText.includes('Configuração inválida')")
    assert 'Última leitura' in content.inner_text() and 'regional-control' in content.inner_text()
    assert 'Second' in page.inner_text('h2')
    page.evaluate('()=>{void viewAwsConnectionConfiguration(7)}')
    page.wait_for_function('calls.length===4')
    assert 'regional-control' not in content.inner_text()
    page.evaluate("$('#aws-connection-configuration-modal').dispatchEvent(new Event('raijin:modal-closed'))")
    assert page.evaluate('calls[3].signal.aborted')


@pytest.mark.parametrize('locale', ['pt-BR', 'en-US'])
@pytest.mark.parametrize('status', ['UNKNOWN', 'COMPATIBLE_AT_LAST_REFRESH',
    'INCOMPATIBLE_AT_LAST_REFRESH', 'ACCOUNT_MISMATCH_AT_LAST_REFRESH'])
def test_display_discloses_origin_cached_age_and_warning_without_cloud_action(page, locale, status):
    install(page, locale, status)
    page.evaluate('viewAwsConnectionConfiguration(7)')
    assert page.evaluate('calls') == [{'path': '/api/aws-connections/7/configuration', 'method': 'GET'}]
    notice = page.locator('[data-aws-configuration-origin]').inner_text()
    assert ('Local registration only' if locale=='en-US' else 'Somente cadastro local') in notice
    assert ('does not validate credentials' if locale=='en-US' else 'não valida credenciais') in notice
    metadata = page.locator('[data-aws-secret-metadata]')
    assert ('Checked at:' if locale=='en-US' else 'Verificado em:') in metadata.inner_text()
    assert ('warning' in metadata.get_attribute('class')) == (status in {
        'INCOMPATIBLE_AT_LAST_REFRESH', 'ACCOUNT_MISMATCH_AT_LAST_REFRESH'})
    if status=='COMPATIBLE_AT_LAST_REFRESH':
        assert ('not a current access validation' if locale=='en-US' else 'não valida o acesso atual') in metadata.inner_text()
    content = page.locator('#aws-connection-configuration-content')
    assert 'sa-east-1' in content.inner_text() and 'regional-control' in content.inner_text()
    assert 'example-control' not in content.inner_text()
    page.locator('#aws-connection-configuration-content summary').click()
    assert ('do not select the region' if locale=='en-US' else 'não selecionam a região') in content.inner_text()
    for value in ('123456789012', 'us-east-1', 'example-control', 'migration-role', 'batch-role',
                  'https://s3.example.invalid', 'https://sts.example.invalid',
                  'https://s3control.example.invalid', '/config/ca.pem', 'path'):
        assert value in page.locator('#aws-connection-configuration-content').inner_text()
    assert page.locator('#aws-connection-configuration-modal').get_attribute('class') == ''


@pytest.mark.parametrize('stamp', [None, 'invalid'])
def test_unknown_metadata_never_fabricates_validation_or_a_timestamp(page, stamp):
    install(page, 'pt-BR', 'UNKNOWN', stamp)
    page.evaluate('viewAwsConnectionConfiguration(7)')
    metadata = page.locator('[data-aws-secret-metadata]').inner_text()
    assert 'sem verificação local disponível' in metadata
    assert 'Verificado em:' not in metadata and 'Invalid Date' not in metadata


def test_old_frozen_response_remains_displayable_and_fields_are_escaped(page):
    install(page, 'en-US', 'UNKNOWN')
    page.evaluate('''()=>{delete data.secret_metadata;data.historical_snapshot=true;
      data.label='<img src=x onerror="window.injected=true">';
      data.migration_role_arn='<svg onload="window.injected=true">';
      data.private_endpoint.s3_endpoint_url='<script>window.injected=true</script>';
      return viewAwsConnectionConfiguration(7)}''')
    assert page.evaluate('window.injected===undefined')
    assert page.locator('#aws-connection-configuration-modal img,#aws-connection-configuration-modal svg,#aws-connection-configuration-modal script').count() == 0
    assert 'not been checked locally' in page.locator('[data-aws-secret-metadata]').inner_text()


def test_archived_connection_does_not_present_active_profile_as_available(page):
    install(page, 'pt-BR', 'UNKNOWN')
    page.evaluate('''()=>{data.archived=true;return viewAwsConnectionConfiguration(7)}''')
    content = page.locator('#aws-connection-configuration-content').inner_text()
    assert 'Conexão arquivada' in content
    assert 'indisponíveis para novos trabalhos' in content
    assert 'sa-east-1' in content and 'regional-control' in content


def test_configuration_locale_switch_keeps_history_and_failed_read_in_context(page):
    install(page, 'pt-BR', 'ACCOUNT_MISMATCH_AT_LAST_REFRESH')
    page.evaluate("""()=>{
      data.label='Salvar';data.archived=true;data.historical_snapshot=true;
      data.batch_operations_role_arn='Unavailable in frozen metadata';
      data.regions.push({aws_region:'sa-east-2',active:false,access_mode:'PRIVATE'});
      return viewAwsConnectionConfiguration(7);
    }""")
    content=page.locator('#aws-connection-configuration-content')
    assert 'Indisponível nos metadados congelados' in content.inner_text()
    assert 'Campos ocultos: access_key_id, secret_access_key' in content.inner_text()
    content.locator('summary').click()
    page.evaluate("""()=>{
      window.api=async()=>{calls.push({method:'GET'});throw Error('internal details')};
      return viewAwsConnectionConfiguration(7);
    }""")
    assert 'Última leitura' in content.inner_text()
    page.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Last read:' in content.inner_text()
    assert 'Archived connection' in content.inner_text()
    assert 'Hidden fields: access_key_id, secret_access_key' in content.inner_text()
    assert 'sa-east-2 · Inactive · — · Private' in content.inner_text()
    assert 'Unavailable in frozen metadata' in content.inner_text()
    assert 'The account at the last Secret refresh' in content.inner_text()
    assert 'internal details' not in content.inner_text()
    assert 'AWS connection configuration: Salvar' in page.locator('h2').inner_text()
    assert content.locator('details[open] summary:focus').count()==1
    page.evaluate("raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Verificado em:' in content.inner_text()
    assert content.locator('details[open] summary:focus').count()==1
    assert page.evaluate('calls.length')==2
