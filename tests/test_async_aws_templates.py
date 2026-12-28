"""The AWS connection template is an explicit, scoped read."""
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from app import main
from test_console_panel_reads_browser import page


@pytest.mark.parametrize('change', [None, 'aws_account_id', 'secret_ocid'])
def test_template_releases_vault_wait_and_rechecks_identity(monkeypatch, change):
    engine = create_engine('sqlite://')
    main.Base.metadata.create_all(engine)
    with Session(engine) as setup:
        conn = main.AwsConnection(id=1, label='test', secret_ocid='test-reference',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='test',
            migration_role_arn='migration', batch_operations_role_arn='batch')
        setup.add(conn)
        for i in range(25):
            setup.add(main.Source(id=i+1, name=f'source-{i}', s3_bucket=f'bucket-{i}',
                destination_bucket='dest', aws_connection=conn, aws_region='us-east-1'))
        setup.commit()
    queries, calls = [], []
    event.listen(engine, 'before_cursor_execute', lambda c, cur, sql, *args: queries.append(sql))
    with Session(engine) as session:
        def vault(ocid):
            calls.append((ocid, session.in_transaction()))
            if change:
                with Session(engine) as writer:
                    setattr(writer.get(main.AwsConnection, 1), change, '987654321012')
                    writer.commit()
            return {}
        monkeypatch.setattr(main, 'aws_secret_payload', vault)
        if change:
            with pytest.raises(main.HTTPException) as exc:
                main.get_aws_connection_permission_template(1, 'MIGRATION', session)
            assert exc.value.status_code == 409
        else:
            data = main.get_aws_connection_permission_template(1, 'MIGRATION', session)
            assert data['source_count'] == len(data['source_buckets']) == 25
            assert len(queries) <= 6
        assert calls == [('test-reference', False)]
    engine.dispose()


@pytest.fixture
def template(page):
    html = Path('app/static/index.html').read_text()
    page.set_content(next(line for line in html.splitlines() if 'id="aws-connection-permission-template-modal"' in line)
                     + '<p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>')
    page.evaluate("""()=>{
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.ask=(message,{confirmLabel})=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=confirmLabel;
        window.approve=resolve;
      });
      window.download=$('#aws-connection-permission-template-download');
      window.output=$('#aws-connection-permission-template-json');
      window.reply=id=>({connection_id:id,connection_label:'test'+id,role:'MIGRATION',source_count:1,
        using_dummy_sources:false,policy:{Statement:[{Sid:'Example'+id}]}});
    }""")
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    for prefix in ['const modalStack=[];', 'function closeAwsConnectionPermissionTemplateModal()']:
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    start = html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('\n}', start)+2])
    page.add_script_tag(content=html[html.index('let awsTemplateSession='):html.index('async function precheckAwsConnection(')])
    return page


browser = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@browser
def test_template_role_and_connection_isolation(template):
    template.evaluate('()=>{void openAwsConnectionPermissionTemplates(1)}')
    template.wait_for_function('calls.length===1')
    assert template.evaluate('download.disabled && !output.value && calls[0].options.readTimeoutMs===0')
    template.evaluate('()=>{void openAwsConnectionPermissionTemplates(2)}')
    template.wait_for_function('calls.length===2')
    assert template.evaluate('calls[0].options.signal.aborted')
    template.evaluate('calls[1].resolve(reply(2))')
    template.wait_for_function('!download.disabled')
    template.evaluate('calls[0].resolve(reply(1))')
    assert template.evaluate("output.value.includes('Example2')")
    template.click('#aws-connection-template-batch')
    template.wait_for_function('calls.length===3')
    assert template.evaluate('download.disabled && !output.value')
    template.evaluate('calls[2].resolve(reply(2))')
    template.wait_for_function("$('#aws-connection-permission-template-note').textContent.includes('indisponível')")
    assert template.evaluate('download.disabled && !output.value')


@browser
def test_failed_refresh_preserves_only_same_role_without_download(template):
    template.evaluate('()=>{void openAwsConnectionPermissionTemplates(1)}')
    template.wait_for_function('calls.length===1')
    template.evaluate('calls[0].resolve(reply(1))')
    template.wait_for_function('!download.disabled')
    template.click('#aws-connection-template-migration')
    template.wait_for_function('calls.length===2')
    template.evaluate("calls[1].reject(new Error('test failure'))")
    template.wait_for_function("$('#aws-connection-permission-template-note').textContent.includes('indisponível')")
    assert template.evaluate("download.disabled && !download.onclick && output.value.includes('Example1')")
    assert 'Versão anterior de' in template.inner_text('#aws-connection-permission-template-note')
    template.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Previous version from' in template.inner_text('#aws-connection-permission-template-note')
    assert template.evaluate("download.disabled && !download.onclick && calls.length===2")


@browser
def test_template_switch_keeps_dummy_confirmation_and_policy(template):
    note = template.locator('#aws-connection-permission-template-note')
    template.evaluate('()=>{void openAwsConnectionPermissionTemplates(1)}')
    template.wait_for_function('calls.length===1')
    template.evaluate("""calls[0].resolve({...reply(1),using_dummy_sources:true,source_count:0,
      warnings:['Bucket de controle fictício: configure uma região antes de aplicar a política.',
      'Sources sem perfil regional ativo: cadastre e revalide antes de considerar a política completa.']})""")
    template.wait_for_function("typeof approve==='function'")
    assert 'Exibir template com exemplos' in template.inner_text('#confirm-modal-submit')
    template.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Replace all DUMMY' in template.inner_text('#confirm-modal-message')
    assert 'Show template with examples' in template.inner_text('#confirm-modal-submit')
    assert template.evaluate("download.disabled && !output.value")
    template.evaluate("approve(true)")
    template.wait_for_function('!download.disabled')
    assert 'Placeholder control bucket' in note.inner_text()
    assert 'no active regional profile' in note.inner_text()
    assert 'Replace every DUMMY' in note.inner_text()
    policy = template.evaluate("output.value")
    template.evaluate("raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Bucket de controle fictício' in note.inner_text()
    assert 'Substitua todos os valores DUMMY' in note.inner_text()
    assert template.evaluate("output.value") == policy
    assert template.evaluate("calls.length===1 && !download.disabled")


@browser
def test_template_late_dummy_confirmation_cannot_enable_download(template):
    template.evaluate('()=>{void openAwsConnectionPermissionTemplates(1)}')
    template.wait_for_function('calls.length===1')
    template.evaluate('calls[0].resolve({...reply(1),using_dummy_sources:true,source_count:0})')
    template.wait_for_function("typeof approve==='function'")
    template.evaluate("()=>{closeAwsConnectionPermissionTemplateModal();void openAwsConnectionPermissionTemplates(2);approve(true)}")
    template.wait_for_function('calls.length===2')
    assert template.evaluate('download.disabled && !output.value')
    template.evaluate('closeAwsConnectionPermissionTemplateModal()')
    assert template.evaluate('calls[1].options.signal.aborted')
