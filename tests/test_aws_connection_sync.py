import json
import os
import pytest
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


_password = Path("/tmp/raijin-test-password-connection-sync")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

from app.main import (
    AwsConnection, AwsConnectionRegion, AwsConnectionRolesUpdate, Base, Source,
    aws_connection_permission_template, get_aws_connection_roles,
    project_aws_permission_templates, sync_aws_connection, update_aws_connection_roles,
)


@pytest.mark.parametrize(('actual', 'expected', 'status', 'normalized'), [
    (None, 'us-east-1', 'PASSED', 'us-east-1'),
    ('EU', 'eu-west-1', 'PASSED', 'eu-west-1'),
    ('sa-east-1', 'us-east-1', 'FAILED', 'sa-east-1'),
    ('us-east-1', None, 'UNKNOWN', 'us-east-1'),
])
def test_bucket_location_evidence_compares_real_region(actual, expected, status, normalized):
    from app.main import aws_bucket_region_check
    s3 = SimpleNamespace(get_bucket_location=lambda **_kwargs: {'LocationConstraint': actual})
    result = aws_bucket_region_check(s3, 'bucket', expected, 'Teste')
    assert result['status'] == status
    assert result['evidence']['bucket_region'] == normalized


def test_generated_migration_policies_use_s3_create_job_action(monkeypatch):
    import app.main as module

    connection = SimpleNamespace(
        id=1, label="Example", secret_ocid="ocid1.vaultsecret.oc1..test",
        aws_account_id="123456789012", control_bucket="example-control-bucket",
        migration_role_arn="arn:aws:iam::123456789012:role/migration",
        batch_operations_role_arn="arn:aws:iam::123456789012:role/batch",
    )
    region = SimpleNamespace(active=True, aws_connection_id=1, control_bucket='example-control-bucket')
    connection.regions = [region]
    source = SimpleNamespace(
        id=1, aws_connection_id=1, aws_connection=connection, aws_connection_region=region,
        s3_bucket="example-source-bucket", s3_prefix="", prefixes=[],
    )
    session = SimpleNamespace(scalars=lambda _query: [source])
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: {})
    monkeypatch.setattr(module, "project_aws_permission_scope_fingerprint", lambda *_args: "test")

    connection_policy = aws_connection_permission_template(session, connection, "MIGRATION")["policy"]
    project = SimpleNamespace(id=1, name="Example")
    project_policy = project_aws_permission_templates(session, project, "MIGRATION")["templates"][0]["policy"]
    for policy in (connection_policy, project_policy):
        actions = {action for statement in policy["Statement"]
                   for action in ([statement["Action"]] if isinstance(statement["Action"], str)
                                  else statement["Action"])}
        assert "s3:CreateJob" in actions
        assert "s3control:CreateJob" not in actions


def test_permission_templates_cover_all_regional_control_buckets(monkeypatch):
    import app.main as module
    regions = [SimpleNamespace(active=True, aws_connection_id=1, control_bucket='control-east'),
               SimpleNamespace(active=True, aws_connection_id=1, control_bucket='control-west')]
    connection = SimpleNamespace(id=1, label='Example', secret_ocid='secret', regions=regions,
        aws_account_id='123456789012', control_bucket='legacy-ignored',
        migration_role_arn='arn:aws:iam::123456789012:role/migration',
        batch_operations_role_arn='arn:aws:iam::123456789012:role/batch')
    sources = [SimpleNamespace(id=i+1, aws_connection_id=1, aws_connection=connection,
        aws_connection_region=region, s3_bucket=f'source-{i}', s3_prefix='', prefixes=[])
        for i, region in enumerate(regions)]
    sources.append(SimpleNamespace(id=3, aws_connection_id=1, aws_connection=connection,
        aws_connection_region=None, s3_bucket='unconfigured', s3_prefix='', prefixes=[]))
    session = SimpleNamespace(scalars=lambda _query: sources)
    monkeypatch.setattr(module, 'aws_secret_payload', lambda _ocid: {})
    monkeypatch.setattr(module, 'project_aws_permission_scope_fingerprint', lambda *_: 'test')
    templates = [aws_connection_permission_template(session, connection, 'MIGRATION'),
        project_aws_permission_templates(session, SimpleNamespace(id=1, name='project'), 'MIGRATION')['templates'][0]]
    for result in templates:
        assert result['control_buckets'] == ['control-east', 'control-west']
        assert result['sources_without_active_region_profile'] == [3]
        statement = next(item for item in result['policy']['Statement'] if item['Sid'] == 'RaijinMigrationControlObjects')
        assert statement['Resource'] == ['arn:aws:s3:::control-east/*', 'arn:aws:s3:::control-west/*']
        assert 'legacy-ignored' not in str(result['policy'])


def test_project_permission_report_never_reuses_client_across_regions(monkeypatch):
    import app.main as module
    from sqlalchemy.ext.compiler import compiles
    from sqlalchemy import BigInteger
    @compiles(BigInteger, 'sqlite')
    def _sqlite_id(_type, _compiler, **_kwargs):
        return 'INTEGER'
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        project = module.MigrationProject(id=1, name='project')
        session.add_all([connection, project])
        for i, code in enumerate(('us-east-1', 'sa-east-1'), 1):
            profile = AwsConnectionRegion(id=i, aws_connection=connection, aws_region=code,
                control_bucket=f'control-{i}', active=True, s3_addressing_style='auto')
            source = Source(id=i, name=f'source-{i}', s3_bucket=f'bucket-{i}',
                aws_region=code, aws_bucket_region=code, aws_connection=connection,
                aws_connection_region=profile, migration_project=project, destination_bucket='dest')
            module.freeze_source_endpoint_configuration(source, connection)
            session.add(source)
        east = session.get(AwsConnectionRegion, 1)
        session.add(Source(id=3, name='source-3', s3_bucket='bucket-3', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=east,
            aws_endpoint_snapshot_json='{"s3_endpoint_url":"https://different.example"}',
            migration_project=project, destination_bucket='dest'))
        session.add(Source(id=4, name='source-4', s3_bucket='bucket-4', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=connection,
            migration_project=project, destination_bucket='dest'))
        session.add(module.Wave(id=99, source_id=3, name='stale-cert', max_bytes=1,
            restore_days=3, restore_tier='BULK', planner_mode='PERMISSION_OPERATIONAL'))
    calls = []
    def connection_probe(connection, sources):
        code = sources[0].aws_region
        route = (code, sources[0].aws_endpoint_snapshot_json)
        calls.append(route)
        return ({'connection_id': connection.id, 'connection_label': connection.label,
                 'control_bucket': sources[0].aws_connection_region.control_bucket, 'checks': []},
                route, None, {'valid': True})
    def source_probe(_session, source, *, s3, **_kwargs):
        if source.id in (3, 4):
            assert s3 is None and _kwargs['connection_preflight_failed']
        else:
            assert s3 == (source.aws_region, source.aws_endpoint_snapshot_json)
        return {'source_id': source.id, 'checks': []}
    monkeypatch.setattr(module, 'project_connection_aws_permission_report', connection_probe)
    monkeypatch.setattr(module, 'project_source_aws_permission_report', source_probe)
    monkeypatch.setattr(module, 'project_aws_permission_scope_fingerprint', lambda *_: 'test')
    monkeypatch.setattr(module, 'permission_restore_candidate', lambda *_: None)
    monkeypatch.setattr(module, 'intelligent_tiering_archive_probe_summary', lambda *_, **_kwargs: {})
    with Session() as session:
        report = module.build_project_aws_permission_report(session, session.get(module.MigrationProject, 1))
        assert len(calls) == 2
        assert {code for code, _snapshot in calls} == {'us-east-1', 'sa-east-1'}
        assert sum(item['checks'][0]['status'] == 'UNKNOWN' for item in report['connections'] if item['checks']) == 2
        invalid = next(item for item in report['connections'] if item['source_ids'] == [3])
        assert invalid['restore_test'].get('existing_wave_id') is None
        assert not report['ready']
    engine.dispose()


def test_permission_probe_rejects_assumed_wrong_aws_account(monkeypatch):
    import app.main as module
    connection = SimpleNamespace(id=1, label='account', secret_ocid='secret',
        aws_account_id='123456789012', migration_role_arn='arn:aws:iam::123456789012:role/migration')
    source = SimpleNamespace(id=1, aws_region='us-east-1', aws_connection=connection,
        aws_connection_region=SimpleNamespace(aws_connection_id=1, aws_region='us-east-1', control_bucket='control'))
    class Client:
        def assume_role(self, **_kwargs):
            return {'Credentials': {'AccessKeyId': 'test', 'SecretAccessKey': 'test', 'SessionToken': 'test'}}
        def get_caller_identity(self):
            return {'Account': '999999999999', 'Arn': 'arn:aws:sts::999999999999:assumed-role/test/test'}
    class FakeSession:
        def client(self, *_args, **_kwargs):
            return Client()
    monkeypatch.setattr(module, 'aws_secret_payload', lambda _: {'aws_account_id':'123456789012',
        'access_key_id':'test', 'secret_access_key':'test'})
    monkeypatch.setattr(module, 'audited_session', lambda **_kwargs: FakeSession())
    monkeypatch.setattr(module, 'source_endpoint_configuration', lambda _: {'sts_endpoint_url':None,
        's3_endpoint_url':None, 's3control_endpoint_url':None, 's3_addressing_style':'auto', 'tls_ca_bundle_path':None})
    report, s3, _, payload = module.project_connection_aws_permission_report(connection, [source])
    assert report['checks'][0]['status'] == 'FAILED'
    assert s3 is None and payload is None


def test_source_permission_probe_rejects_unaligned_source_even_with_shared_client(monkeypatch):
    import app.main as module
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        source = Source(id=1, name='source', s3_bucket='bucket', destination_bucket='dest',
            aws_region='sa-east-1', aws_bucket_region='sa-east-1', aws_connection=connection)
        session.add(source)
    class NoAws:
        def __getattr__(self, _name):
            pytest.fail('Source desalinhada não deve usar cliente compartilhado')
    monkeypatch.setattr(module, 'aws_secret_payload', lambda *_: pytest.fail('Não acessar secret'))
    with Session() as session:
        report = module.project_source_aws_permission_report(session, session.get(Source, 1),
            s3=NoAws(), payload={'aws_account_id': '123456789012'})
        assert report['checks'][0]['status'] == 'UNKNOWN'
        assert report['checks'][0]['capability'] == 'Configuração regional AWS'
    engine.dispose()


@pytest.mark.parametrize('account_matches', [True, False])
def test_source_permission_probe_uses_regional_sts_and_checks_identity(monkeypatch, account_matches):
    import app.main as module
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='sa-east-1', control_bucket='legacy',
            sts_endpoint_url='https://legacy.example', migration_role_arn='role')
        profile = AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='regional', active=True, sts_endpoint_url='https://regional.example',
            s3_addressing_style='auto')
        source = Source(id=1, name='source', s3_bucket='bucket', destination_bucket='dest',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=connection,
            aws_connection_region=profile)
        module.freeze_source_endpoint_configuration(source, connection)
        session.add(source)
    calls = []
    class Client:
        def assume_role(self, **_kw):
            return {'Credentials': {'AccessKeyId':'a', 'SecretAccessKey':'b', 'SessionToken':'c'}}
        def get_caller_identity(self):
            return {'Account':'123456789012' if account_matches else '999999999999'}
        def get_bucket_location(self, **_kw): return {'LocationConstraint':'us-east-1'}
        def list_objects_v2(self, **_kw): return {'Contents':[]}
    class FakeSession:
        def client(self, service, **kwargs):
            calls.append((service, kwargs.get('endpoint_url')))
            return Client()
    monkeypatch.setattr(module, 'aws_secret_payload', lambda _id: {
        'aws_account_id':'123456789012', 'access_key_id':'a', 'secret_access_key':'b'})
    monkeypatch.setattr(module, 'audited_session', lambda **_kw: FakeSession())
    with Session() as session:
        report = module.project_source_aws_permission_report(session, session.get(Source, 1))
    assert [endpoint for service, endpoint in calls if service == 'sts'] == [
        'https://regional.example', 'https://regional.example']
    assert not any(endpoint == 'https://legacy.example' for _, endpoint in calls)
    if account_matches:
        assert any(check['permission'] == 's3:ListBucket' for check in report['checks'])
    else:
        assert report['checks'][0]['status'] == 'FAILED'
        assert not any(service == 's3' for service, _ in calls)
    engine.dispose()


def test_source_permission_probe_without_profile_never_loads_credentials(monkeypatch):
    import app.main as module
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        connection = AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        session.add(Source(id=1, name='source', s3_bucket='bucket', destination_bucket='dest',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=connection))
    monkeypatch.setattr(module, 'aws_secret_payload', lambda _id: pytest.fail('Não deve consultar credencial'))
    with Session() as session:
        report = module.project_source_aws_permission_report(session, session.get(Source, 1))
    assert report['checks'][0]['status'] == 'UNKNOWN'
    engine.dispose()


def test_saved_report_refresh_keeps_certification_in_its_regional_source_group(monkeypatch):
    import app.main as module
    from sqlalchemy.ext.compiler import compiles
    from sqlalchemy import BigInteger
    @compiles(BigInteger, 'sqlite')
    def _sqlite_id(_type, _compiler, **_kwargs):
        return 'INTEGER'
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(module, 'project_aws_permission_scope_fingerprint', lambda *_: 'unchanged')
    monkeypatch.setattr(module, 'intelligent_tiering_archive_probe_summary', lambda *_, **_kwargs: {})
    with Session.begin() as session:
        session.add(module.MigrationProject(id=1, name='project'))
        session.add(AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket=''))
        for i, code in enumerate(('us-east-1', 'sa-east-1'), 1):
            session.add(Source(id=i, name=f'source-{i}', s3_bucket=f'bucket-{i}', aws_region=code,
                aws_connection_id=1, migration_project_id=1, destination_bucket='dest'))
            session.add(module.Wave(id=i, source_id=i, name=f'wave-{i}', max_bytes=1,
                restore_days=3, restore_tier='BULK', planner_mode='PERMISSION_OPERATIONAL'))
        module.persist_project_aws_permission_report(session, {'project_id':1, 'scope_fingerprint':'unchanged',
            'connections':[{'connection_id':1, 'source_ids':[1], 'checks':[]},
                           {'connection_id':1, 'source_ids':[2], 'checks':[]}], 'sources':[], 'ready':True})
    with Session() as session:
        report = module.get_migration_project_aws_permissions_report(1, session)
        assert [part['restore_test']['existing_wave_id'] for part in report['connections']] == [1, 2]
    monkeypatch.setattr(module, 'project_aws_permission_scope_fingerprint', lambda *_: 'changed')
    with Session() as session:
        report = module.get_migration_project_aws_permissions_report(1, session)
        assert report['scope_changed_since_validation'] and report['ready'] is False
        assert all('restore_test' not in part for part in report['connections'])
    engine.dispose()


def test_roles_modal_reads_current_saved_arns(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'roles.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)
    with Session() as session:
        connection = AwsConnection(
            label="Example", secret_ocid="ocid1.vaultsecret.oc1..roles",
            aws_account_id="123456789012", default_region="us-east-1",
            control_bucket="example-control-bucket",
        )
        session.add(connection)
        session.commit()
        migration = "arn:aws:iam::123456789012:role/new-migration"
        batch = "arn:aws:iam::123456789012:role/new-batch"
        update_aws_connection_roles(connection.id, AwsConnectionRolesUpdate(
            migration_role_arn=migration, batch_operations_role_arn=batch,
        ), session)
        assert get_aws_connection_roles(connection.id, session) == {
            "migration_role_arn": migration,
            "batch_operations_role_arn": batch,
        }


def test_roles_modal_does_not_read_roles_from_secret(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'legacy-roles.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    roles = {
        "migration_role_arn": "arn:aws:iam::123456789012:role/legacy-migration",
        "batch_operations_role_arn": "arn:aws:iam::123456789012:role/legacy-batch",
    }
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: roles)
    with Session() as session:
        connection = AwsConnection(
            label="Legacy", secret_ocid="ocid1.vaultsecret.oc1..legacy-roles",
            aws_account_id="123456789012", default_region="us-east-1",
            control_bucket="example-control-bucket",
        )
        session.add(connection)
        session.commit()
        assert get_aws_connection_roles(connection.id, session) == {
            "migration_role_arn": "", "batch_operations_role_arn": "",
        }


def test_sync_is_retired_without_mutating_connection_or_sources(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'connection-sync.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    secret_ocid = "ocid1.vaultsecret.oc1..connection-sync"
    secret = {
        "schema_version": 1,
        "connection_name": "Updated endpoint",
        "aws_account_id": "123456789012",
        "default_region": "sa-east-1",
        "bootstrap_access_key_id": "AKIAEXAMPLE",
        "bootstrap_secret_access_key": "secret",
        "migration_role_arn": "arn:aws:iam::123456789012:role/migration",
        "batch_operations_role_arn": "arn:aws:iam::123456789012:role/batch",
        "control_bucket": "updated-control-bucket",
        "private_endpoint": {
            "s3_endpoint_url": "https://bucket.vpce-0123456789abcdef0-abc.s3.sa-east-1.vpce.amazonaws.com",
            "s3_addressing_style": "auto",
        },
    }
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: secret)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)

    with Session() as session:
        connection = AwsConnection(
            label="Connection", secret_ocid=secret_ocid, aws_account_id="123456789012",
            default_region="us-east-1", control_bucket="old-control-bucket",
            s3_endpoint_url="https://bucket.vpce-old.s3.us-east-1.vpce.amazonaws.com",
        )
        failed = Source(
            name="failed-discovery", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", status="DISCOVERY_FAILED", aws_connection=connection,
            aws_endpoint_snapshot_json=json.dumps({"s3_endpoint_url": connection.s3_endpoint_url}),
        )
        active = Source(
            name="active-discovery", s3_bucket="source-two", aws_region="us-east-1",
            destination_bucket="destination-two", status="DISCOVERING", aws_connection=connection,
            aws_endpoint_snapshot_json=json.dumps({"s3_endpoint_url": connection.s3_endpoint_url}),
        )
        session.add_all([connection, failed, active])
        session.commit()

        from fastapi import HTTPException
        import pytest
        with pytest.raises(HTTPException) as error:
            sync_aws_connection(connection.id, session)
        assert error.value.status_code == 410
        assert connection.default_region == "us-east-1"
        assert connection.control_bucket == "old-control-bucket"
        assert json.loads(failed.aws_endpoint_snapshot_json)["s3_endpoint_url"] == connection.s3_endpoint_url


def test_v2_precheck_uses_regional_endpoint_and_current_credentials(tmp_path, monkeypatch):
    import app.main as module
    import boto3

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'v2-precheck.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    calls = []

    class Client:
        def get_caller_identity(self):
            return {"Account": "123456789012"}

        def assume_role(self, **kwargs):
            calls.append(("assume_role", kwargs["RoleArn"]))
            return {"Credentials": {"AccessKeyId": "ASSUMED", "SecretAccessKey": "assumed-secret", "SessionToken": "token"}}

        def head_bucket(self, **kwargs):
            calls.append(("head_bucket", kwargs["Bucket"]))
            return {'ResponseMetadata': {'HTTPHeaders': {'x-amz-bucket-region': 'us-east-1'}}}

    class FakeSession:
        def __init__(self, **kwargs):
            calls.append(("session", kwargs["aws_access_key_id"], kwargs["region_name"]))

        def client(self, service, **kwargs):
            calls.append(("client", service, kwargs["endpoint_url"]))
            return Client()

    monkeypatch.setattr(boto3, "Session", FakeSession)
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: {
        "schema_version": 2, "aws_account_id": "123456789012",
        "access_key_id": "AKIA-V2", "secret_access_key": "v2-secret",
    })
    with Session() as session:
        connection = AwsConnection(label="Bioinfo", secret_ocid="ocid1.vaultsecret.oc1..v2",
                                   aws_account_id="123456789012", default_region="", control_bucket="",
                                   migration_role_arn="arn:aws:iam::123456789012:role/migration")
        connection.regions.append(AwsConnectionRegion(aws_region="us-east-1", control_bucket="regional-control",
            sts_endpoint_url="https://sts.example.internal", active=True))
        session.add(connection)
        session.commit()
        result = module.validate_aws_connection(connection)

    assert result["status"] == "VALIDATED"
    assert ("session", "AKIA-V2", "us-east-1") in calls
    assert ("client", "sts", "https://sts.example.internal") in calls
    assert ("head_bucket", "regional-control") in calls


@pytest.mark.parametrize('case', ['WRONG_REGION', 'ACCESS_DENIED', 'NO_REGION_HEADER'])
def test_connection_precheck_never_accepts_unverified_control_bucket(monkeypatch, case):
    import app.main as module
    class Denied(Exception):
        response = {'ResponseMetadata': {'HTTPHeaders': {'x-amz-bucket-region':'us-east-1'}}}
    class Client:
        def get_caller_identity(self): return {'Account':'123456789012'}
        def assume_role(self, **_kwargs):
            return {'Credentials': {'AccessKeyId':'test', 'SecretAccessKey':'test', 'SessionToken':'test'}}
        def head_bucket(self, **_kwargs):
            if case == 'ACCESS_DENIED': raise Denied()
            headers = {} if case == 'NO_REGION_HEADER' else {'x-amz-bucket-region':'sa-east-1'}
            return {'ResponseMetadata': {'HTTPHeaders': headers}}
    class FakeSession:
        def client(self, *_args, **_kwargs): return Client()
    monkeypatch.setattr(module, 'aws_secret_payload', lambda _: {'aws_account_id':'123456789012',
        'access_key_id':'test', 'secret_access_key':'test'})
    monkeypatch.setattr(module, 'audited_session', lambda **_kwargs: FakeSession())
    region = AwsConnectionRegion(aws_region='us-east-1', control_bucket='control', active=True,
        s3_addressing_style='auto')
    connection = SimpleNamespace(id=1, regions=[region], aws_account_id='123456789012',
        secret_ocid='secret', migration_role_arn='arn:aws:iam::123456789012:role/migration')
    with pytest.raises(RuntimeError):
        module.validate_aws_connection(connection)
