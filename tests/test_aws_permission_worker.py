from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

import test_maintenance_http  # Configure application before importing it.
from app import main, aws_permission_jobs as jobs, aws_permission_worker as worker


def test_worker_runs_only_requested_source_probe(monkeypatch):
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
        job, _ = jobs.enqueue(conn, project_id=1, source_id=2, permission='s3:ListBucket',
                              prefix='data/', context_fingerprint='a' * 64)
    project = SimpleNamespace(id=1)
    source = SimpleNamespace(id=2, archived_at=None, migration_project_id=1)
    calls = []
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda *_: 'a' * 64)
    monkeypatch.setattr(main, 'project_source_aws_permission_report', lambda _session, _source, **kwargs:
                        calls.append(kwargs) or {'checks': [{'permission': kwargs['permission'], 'status': 'PASSED'}]})
    with Session(engine) as session:
        monkeypatch.setattr(session, 'get', lambda model, _id: project if model is main.MigrationProject else source)
        assert worker.run_one(session)
        row = session.execute(select(jobs.jobs).where(jobs.jobs.c.id == job['id'])).mappings().one()
        assert row['state'] == 'COMPLETED'
        assert 'PASSED' in row['result_json']
    assert calls == [{'permission': 's3:ListBucket', 'prefix': 'data/'}]


def test_worker_refuses_to_claim_during_maintenance(monkeypatch):
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
        job, _ = jobs.enqueue(conn, project_id=1, source_id=2, permission='s3:ListBucket',
                              prefix='', context_fingerprint='a' * 64)
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': True})
    with Session(engine) as session:
        assert not worker.run_one(session)
        assert session.execute(select(jobs.jobs.c.state).where(jobs.jobs.c.id == job['id'])).scalar_one() == 'QUEUED'


def test_worker_can_test_connection_with_valid_route_and_unknown_bucket_region(monkeypatch):
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
        job, _ = jobs.enqueue(conn, project_id=1, source_id=2, scope='CONNECTION',
            permission='sts:AssumeRole', prefix=None, context_fingerprint='a' * 64)
    project = SimpleNamespace(id=1)
    source = SimpleNamespace(id=2, archived_at=None, migration_project_id=1, aws_connection=object())
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda *_: 'a' * 64)
    monkeypatch.setattr(main, 'source_permission_route_ready', lambda *_: True)
    monkeypatch.setattr(main, 'project_connection_aws_permission_report', lambda *_a, **_k:
        ({'checks': [{'permission': 'sts:AssumeRole', 'status': 'PASSED'}]}, None, None, None))
    with Session(engine) as session:
        monkeypatch.setattr(session, 'get', lambda model, _id: project if model is main.MigrationProject else source)
        assert worker.run_one(session)
        row = session.execute(select(jobs.jobs).where(jobs.jobs.c.id == job['id'])).mappings().one()
        assert row['state'] == 'COMPLETED' and 'PASSED' in row['result_json']


def test_connection_assume_role_probe_never_lists_bucket(monkeypatch):
    calls = []
    class Client:
        def assume_role(self, **_kwargs):
            calls.append('assume')
            return {'Credentials': {'AccessKeyId': 'key', 'SecretAccessKey': 'secret', 'SessionToken': 'token'},
                    'ResponseMetadata': {'RequestId': 'sts-request-1', 'HTTPStatusCode': 200}}
        def get_caller_identity(self):
            calls.append('identity')
            return {'Account': '123456789012', 'Arn': 'assumed-role'}
        def list_objects_v2(self, **_kwargs):
            raise AssertionError('individual STS probe must not list buckets')
    class AwsSession:
        def client(self, *_args, **_kwargs):
            return Client()
    connection = SimpleNamespace(id=7, label='connection', secret_ocid='test', aws_account_id='123456789012')
    source = SimpleNamespace(id=3, aws_region='us-east-1')
    monkeypatch.setattr(main, 'source_control_bucket', lambda *_a: 'control-bucket')
    monkeypatch.setattr(main, 'source_endpoint_configuration', lambda *_a: {})
    monkeypatch.setattr(main, 'aws_client_options_from_endpoint_configuration', lambda *_a: {})
    monkeypatch.setattr(main, 'aws_secret_payload', lambda *_a: {'access_key_id': 'key', 'secret_access_key': 'secret', 'aws_account_id': '123456789012'})
    monkeypatch.setattr(main, 'connection_role_arn', lambda *_a: 'role')
    monkeypatch.setattr(main, 'audited_session', lambda **_kwargs: AwsSession())
    report, *_ = main.project_connection_aws_permission_report(connection, [source], permission='sts:AssumeRole')
    assert calls == ['assume', 'identity']
    assert [check['permission'] for check in report['checks']] == ['sts:AssumeRole']
    assert report['checks'][0]['evidence']['request_id'] == 'sts-request-1'


def test_connection_put_object_simulates_without_writing(monkeypatch):
    calls = []
    class Client:
        def assume_role(self, **_kwargs):
            return {'Credentials': {'AccessKeyId': 'key', 'SecretAccessKey': 'secret', 'SessionToken': 'token'}}
        def get_caller_identity(self):
            return {'Account': '123456789012', 'Arn': 'assumed-role'}
        def simulate_principal_policy(self, **kwargs):
            calls.append(kwargs)
            return {'EvaluationResults': [{'EvalDecision': 'allowed'}]}
        def put_object(self, **_kwargs):
            raise AssertionError('simulation must not write')
    class AwsSession:
        def client(self, *_args, **_kwargs):
            return Client()
    connection = SimpleNamespace(id=7, label='connection', secret_ocid='test', aws_account_id='123456789012')
    source = SimpleNamespace(id=3, aws_region='us-east-1')
    monkeypatch.setattr(main, 'source_control_bucket', lambda *_a: 'control-bucket')
    monkeypatch.setattr(main, 'source_endpoint_configuration', lambda *_a: {'tls_ca_bundle_path': None})
    monkeypatch.setattr(main, 'aws_client_options_from_endpoint_configuration', lambda *_a: {})
    monkeypatch.setattr(main, 'aws_secret_payload', lambda *_a: {'access_key_id': 'key', 'secret_access_key': 'secret', 'aws_account_id': '123456789012'})
    monkeypatch.setattr(main, 'connection_role_arn', lambda *_a: 'role')
    monkeypatch.setattr(main, 'audited_session', lambda **_kwargs: AwsSession())
    report, *_ = main.project_connection_aws_permission_report(connection, [source], permission='s3:PutObject')
    assert len(calls) == 1 and calls[0]['ActionNames'] == ['s3:PutObject']
    assert report['checks'][0]['method'] == 'IAM_SIMULATION'
    assert report['checks'][0]['status'] == 'UNKNOWN'
