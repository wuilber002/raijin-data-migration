from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

import test_maintenance_http  # Configure application before importing it.
from test_cost_pricing_reads_postgres import pricing_postgres
from app import main, aws_permission_jobs as jobs, aws_permission_worker as worker


def test_worker_only_enables_put_for_durably_confirmed_jobs(monkeypatch):
    from app.aws_permission_probes import CONFIRMED_PUT_MARKER
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
        legacy, _ = jobs.enqueue(conn, project_id=1, source_id=2, scope='CONNECTION',
            permission='s3:PutObject', prefix=None, context_fingerprint='a' * 64)
        approved, _ = jobs.enqueue(conn, project_id=1, source_id=2, scope='CONNECTION',
            permission='s3:PutObject', prefix=CONFIRMED_PUT_MARKER, context_fingerprint='a' * 64)
    project = SimpleNamespace(id=1)
    source = SimpleNamespace(id=2, archived_at=None, migration_project_id=1, aws_connection=object())
    calls = []
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda *_: 'a' * 64)
    monkeypatch.setattr(main, 'source_permission_route_ready', lambda *_: True)
    monkeypatch.setattr(main, 'project_connection_aws_permission_report', lambda *_a, **kwargs:
        calls.append(kwargs) or ({'checks': []}, None, None, None))
    with Session(engine) as session:
        monkeypatch.setattr(session, 'get', lambda model, _id: project if model is main.MigrationProject else source)
        assert worker.run_one(session) and worker.run_one(session)
    assert calls == [{'permission': 's3:PutObject', 'put_probe_id': None},
                     {'permission': 's3:PutObject', 'put_probe_id': approved['id']}]
    assert legacy['id'] != approved['id']


def test_put_probe_reports_success_and_ambiguous_conflict_without_extra_operations(monkeypatch):
    from botocore.exceptions import ClientError
    calls = []
    class Client:
        conflict = False
        def assume_role(self, **_kwargs):
            return {'Credentials': {'AccessKeyId': 'key', 'SecretAccessKey': 'secret', 'SessionToken': 'token'}}
        def get_caller_identity(self):
            return {'Account': '123456789012', 'Arn': 'assumed-role'}
        def put_object(self, **kwargs):
            calls.append(kwargs)
            if self.conflict:
                raise ClientError({'Error': {'Code': 'PreconditionFailed'},
                    'ResponseMetadata': {'HTTPStatusCode': 412, 'RequestId': 'request-2'}}, 'PutObject')
            return {'ResponseMetadata': {'HTTPStatusCode': 200, 'RequestId': 'request-1'}}
    client = Client()
    class AwsSession:
        def client(self, *_args, **_kwargs): return client
    connection = SimpleNamespace(id=7, label='connection', secret_ocid='test', aws_account_id='123456789012')
    source = SimpleNamespace(id=3, aws_region='us-east-1')
    monkeypatch.setattr(main, 'source_control_bucket', lambda *_a: 'control-bucket')
    monkeypatch.setattr(main, 'source_endpoint_configuration', lambda *_a: {})
    monkeypatch.setattr(main, 'aws_client_options_from_endpoint_configuration', lambda *_a: {})
    monkeypatch.setattr(main, 'aws_secret_payload', lambda *_a: {'access_key_id': 'key', 'secret_access_key': 'secret', 'aws_account_id': '123456789012'})
    monkeypatch.setattr(main, 'connection_role_arn', lambda *_a: 'role')
    monkeypatch.setattr(main, 'audited_session', lambda **_kwargs: AwsSession())
    report, *_ = main.project_connection_aws_permission_report(connection, [source], permission='s3:PutObject', put_probe_id='a'*32)
    assert report['checks'][0]['status'] == 'PASSED' and len(calls) == 1
    assert report['checks'][0]['evidence']['request_id'] == 'request-1'
    client.conflict = True
    report, *_ = main.project_connection_aws_permission_report(connection, [source], permission='s3:PutObject', put_probe_id='a'*32)
    assert report['checks'][0]['status'] == 'UNKNOWN' and len(calls) == 2
    assert report['checks'][0]['evidence']['http_status'] == 412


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


def test_deployed_discovery_entrypoint_consumes_existing_probe(monkeypatch):
    from app import discovery_execution
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
        job, _ = jobs.enqueue(conn, project_id=1, source_id=2, permission='s3:ListBucket',
                              prefix='data/', context_fingerprint='a' * 64)
    project = SimpleNamespace(id=1)
    source = SimpleNamespace(id=2, archived_at=None, migration_project_id=1)
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda *_: 'a' * 64)
    monkeypatch.setattr(main, 'project_source_aws_permission_report', lambda *_a, **_k:
        {'checks': [{'permission': 's3:ListBucket', 'status': 'PASSED'}]})
    class ProbeSession(Session):
        def get(self, model, _id, **_kwargs):
            return project if model is main.MigrationProject else source
    monkeypatch.setattr(discovery_execution, 'SessionLocal', lambda: ProbeSession(engine))
    monkeypatch.setattr(discovery_execution, 'runtime_settings', lambda _session:
        (_ for _ in ()).throw(AssertionError('Probe must end this worker turn')))
    discovery_execution.run_once.__wrapped__('raikou-ko')
    with engine.connect() as conn:
        row = conn.execute(select(jobs.jobs).where(jobs.jobs.c.id == job['id'])).mappings().one()
        assert row['state'] == 'COMPLETED'
        assert 'PASSED' in row['result_json']


def test_deployed_discovery_entrypoint_resumes_discovery_when_probe_queue_empty(monkeypatch):
    from app import discovery_execution
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        jobs.install(conn)
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(discovery_execution, 'SessionLocal', lambda: Session(engine))
    class DiscoveryReached(Exception):
        pass
    def reached(_session):
        raise DiscoveryReached
    monkeypatch.setattr(discovery_execution, 'runtime_settings', reached)
    import pytest
    with pytest.raises(DiscoveryReached):
        discovery_execution.run_once.__wrapped__('raikou-ko')


def test_deployed_entrypoint_processes_persisted_queue_on_postgres(pricing_postgres, monkeypatch):
    from app import discovery_execution
    engine = pricing_postgres
    with engine.begin() as conn:
        jobs.install(conn)
        first, _ = jobs.enqueue(conn, project_id=1, source_id=2, permission='s3:ListBucket',
                                prefix='data/', context_fingerprint='a' * 64)
        second, _ = jobs.enqueue(conn, project_id=1, source_id=2, permission='s3:GetBucketLocation',
                                 prefix=None, context_fingerprint='a' * 64)
    project = SimpleNamespace(id=1)
    source = SimpleNamespace(id=2, archived_at=None, migration_project_id=1)
    monkeypatch.setattr(worker.maintenance, 'locked_control', lambda *_a, **_k: {'active': False})
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda *_: 'a' * 64)
    monkeypatch.setattr(main, 'project_source_aws_permission_report', lambda *_a, **kwargs:
        {'checks': [{'permission': kwargs['permission'], 'status': 'PASSED'}]})
    class ProbeSession(Session):
        def get(self, model, _id, **_kwargs):
            return project if model is main.MigrationProject else source
    monkeypatch.setattr(discovery_execution, 'SessionLocal', lambda: ProbeSession(engine))
    for expected in (first, second):
        discovery_execution.run_once.__wrapped__('raikou-ko')
        with engine.connect() as conn:
            row = conn.execute(select(jobs.jobs).where(jobs.jobs.c.id == expected['id'])).mappings().one()
            assert row['state'] == 'COMPLETED'
            assert expected['permission'] in row['result_json']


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


def test_legacy_operational_probe_neither_simulates_nor_writes(monkeypatch):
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
    assert calls == []
    assert report['checks'][0]['method'] == 'OPERATIONAL_CERTIFICATION_REQUIRED'
    assert report['checks'][0]['status'] == 'UNKNOWN'
