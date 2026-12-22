import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session
from types import SimpleNamespace

from app import aws_region_catalog_store as store, main
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('path, method, expected', [
    ('/api/aws-connections/region-catalog', 'GET', main.ConsoleRole.OPERATOR),
    ('/api/aws-connections/region-catalog/refresh', 'POST', main.ConsoleRole.OPERATOR),
    ('/api/aws-connections/7/regions', 'GET', main.ConsoleRole.OPERATOR),
    ('/api/aws-connections/7/regions', 'POST', main.ConsoleRole.OPERATOR),
    ('/api/aws-connections/7/regions/3', 'PUT', main.ConsoleRole.OPERATOR),
    ('/api/sources/5/region-revalidate', 'POST', main.ConsoleRole.OPERATOR),
])
def test_regional_routes_use_intended_role_policy(path, method, expected):
    assert main.auth_route_requirement(path, method) == expected


def test_explicit_access_mode_validation_and_tls_preservation():
    region = main.AwsConnectionRegion()
    common = dict(aws_region='us-east-1', control_bucket='control-bucket')
    with pytest.raises(HTTPException):
        main.apply_aws_connection_region(region, main.AwsConnectionRegionCreate(
            **common, access_mode='PUBLIC', s3_endpoint_url='https://s3.us-east-1.amazonaws.com'))
    with pytest.raises(HTTPException):
        main.apply_aws_connection_region(region, main.AwsConnectionRegionCreate(**common, access_mode='PRIVATE'))
    with pytest.raises(HTTPException):
        main.apply_aws_connection_region(region, main.AwsConnectionRegionCreate(
            **common, access_mode='PRIVATE', s3_endpoint_url='https://s3.us-east-1.amazonaws.com'))
    with pytest.raises(HTTPException):
        main.apply_aws_connection_region(region, main.AwsConnectionRegionCreate(
            **common, access_mode='PRIVATE', s3_endpoint_url='https://bucket.vpce-example.s3.sa-east-1.vpce.amazonaws.com'))
    main.apply_aws_connection_region(region, main.AwsConnectionRegionCreate(
        **common, access_mode='PRIVATE', s3_endpoint_url='https://bucket.vpce-example.s3.us-east-1.vpce.amazonaws.com',
        tls_ca_bundle_path='/etc/pki/custom.pem'))
    assert region.tls_ca_bundle_path == '/etc/pki/custom.pem'
    assert main.aws_connection_region_dict(region)['access_mode'] == 'PRIVATE'


def test_legacy_mixed_mode_is_not_described_as_public():
    region = main.AwsConnectionRegion(sts_endpoint_url='https://sts.example.com')
    assert main.aws_connection_region_dict(region)['access_mode'] == 'LEGACY_MIXED'


@pytest.mark.parametrize('field,endpoint', [
    ('sts_endpoint_url', 'https://sts.us-east-1.amazonaws.com'),
    ('s3control_endpoint_url', 'https://s3-control.us-east-1.amazonaws.com'),
    ('sts_endpoint_url', 'https://sts.cn-north-1.amazonaws.com.cn'),
])
def test_private_profile_rejects_explicit_public_aws_service_endpoint(field, endpoint):
    payload = dict(aws_region='us-east-1', control_bucket='control-bucket', access_mode='PRIVATE',
        s3_endpoint_url='https://bucket.vpce-example.s3.us-east-1.vpce.amazonaws.com')
    payload[field] = endpoint
    with pytest.raises(HTTPException, match='endpoint .* público'):
        main.apply_aws_connection_region(main.AwsConnectionRegion(), main.AwsConnectionRegionCreate(**payload))


def test_archived_connection_profiles_are_read_only():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1, label='archived', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='', archived_at=main.utcnow()))
        session.add(main.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1',
            control_bucket='old-control', active=True))
        session.commit()
        assert len(main.list_aws_connection_regions(1, session)) == 1
        create = main.AwsConnectionRegionCreate(aws_region='us-east-1', control_bucket='new-control', access_mode='PUBLIC')
        update = main.AwsConnectionRegionUpdate(aws_region='us-east-1', control_bucket='new-control', access_mode='PUBLIC')
        for operation in (lambda: main.create_aws_connection_region(1, create, session),
                          lambda: main.update_aws_connection_region(1, 1, update, session)):
            with pytest.raises(HTTPException) as error:
                operation()
            assert error.value.status_code == 409
        assert session.get(main.AwsConnectionRegion, 1).control_bucket == 'old-control'
    engine.dispose()


@pytest.mark.parametrize(('field', 'endpoint', 'service'), [
    ('s3control_endpoint_url', 'https://control.vpce-example.s3.sa-east-1.vpce.amazonaws.com', 'S3 Control'),
    ('s3control_endpoint_url', 'https://s3-control.sa-east-1.amazonaws.com', 'S3 Control'),
    ('sts_endpoint_url', 'https://vpce-example.sts.sa-east-1.vpce.amazonaws.com', 'STS'),
])
def test_rejects_known_mismatched_control_and_sts_regions(field, endpoint, service):
    region = main.AwsConnectionRegion(aws_region='us-east-1', control_bucket='old-control')
    payload = main.AwsConnectionRegionCreate(aws_region='us-east-1', control_bucket='new-control',
        access_mode='PRIVATE', s3_endpoint_url='https://bucket.vpce-example.s3.us-east-1.vpce.amazonaws.com',
        **{field: endpoint})
    with pytest.raises(HTTPException) as error:
        main.apply_aws_connection_region(region, payload)
    assert error.value.status_code == 422 and service in error.value.detail
    assert region.control_bucket == 'old-control'


def test_matching_or_unknown_regional_endpoints_are_not_rejected_by_hostname():
    payload = main.AwsConnectionRegionCreate(aws_region='us-east-1', control_bucket='control-bucket',
        access_mode='PRIVATE', s3_endpoint_url='https://bucket.vpce-example.s3.us-east-1.vpce.amazonaws.com',
        s3control_endpoint_url='https://control.vpce-example.s3.us-east-1.vpce.amazonaws.com',
        sts_endpoint_url='https://sts.private.example')
    region = main.AwsConnectionRegion()
    main.apply_aws_connection_region(region, payload)
    assert region.s3control_endpoint_url == payload.s3control_endpoint_url
    assert main.aws_regional_service_endpoint_region(payload.sts_endpoint_url) is None


def test_region_creation_rejects_codes_not_in_saved_catalog():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    main.AwsConnection.__table__.create(engine)
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code': 'us-east-1', 'name': 'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
        connection.execute(main.AwsConnection.__table__.insert().values(id=2, label='connection',
            secret_ocid='secret', aws_account_id='123456789012', default_region='', control_bucket=''))
    with Session(engine) as session:
        payload = main.AwsConnectionRegionCreate(aws_region='sa-east-1', control_bucket='control-bucket', access_mode='PUBLIC')
        with pytest.raises(HTTPException) as error:
            main.create_aws_connection_region(2, payload, session)
        assert error.value.status_code == 422
        assert 'catálogo' in error.value.detail
    engine.dispose()


@pytest.mark.parametrize('active', [False, True])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_region_creation_respects_requested_activation(monkeypatch, active, backend, request):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1','name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
        connection.execute(main.AwsConnection.__table__.insert().values(id=2, label='connection',
            secret_ocid='secret', aws_account_id='123456789012', default_region='', control_bucket=''))
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    with Session(engine) as session:
        payload = main.AwsConnectionRegionCreate(aws_region='us-east-1', control_bucket='control-bucket',
                                                 access_mode='PUBLIC', active=active)
        result = main.create_aws_connection_region(2, payload, session)
        assert result['active'] is active
        profile = session.get(main.AwsConnectionRegion, result['id'])
        assert profile.active is active
        connection = session.get(main.AwsConnection, 2)
        source = main.Source(name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection_id=connection.id, aws_connection_region_id=profile.id,
            aws_connection=connection, aws_connection_region=profile,
            destination_bucket='destination')
        main.freeze_source_endpoint_configuration(source, connection)
        assert main.source_region_alignment(source)['ready'] is active
    if backend == 'sqlite':
        engine.dispose()


def test_catalog_read_requires_operator_and_never_mutates_or_calls_aws(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
    assert main.auth_route_requirement('/api/aws-connections/region-catalog', 'GET') == main.ConsoleRole.OPERATOR
    monkeypatch.setattr(main, 'aws_secret_payload', lambda *_: (_ for _ in ()).throw(AssertionError('AWS I/O')))
    statements = []
    event.listen(engine, 'before_cursor_execute', lambda _c, _cu, sql, *_: statements.append(sql))
    with Session(engine) as session:
        response = main.get_aws_region_catalog(session)
        assert response['total'] == 1 and response['regions'][0]['code'] == 'us-east-1'
        assert response['revision'] == 1 and response['last_success_at'] is not None
    assert all(statement.lstrip().upper().startswith('SELECT') for statement in statements)
    engine.dispose()


def test_refresh_releases_database_transaction_and_preserves_snapshot_on_failure(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        store.install(connection)
    events = []
    monkeypatch.setattr(main, 'record_event', lambda _session, kind, message: events.append((kind, message)))
    with Session(engine) as session:
        def fetch():
            assert not session.in_transaction()
            return [{'code':'us-east-1', 'name':'US East'}]
        monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fetch)
        result = main.refresh_aws_region_catalog(session)
        assert result['total'] == 1 and result['revision'] == 1
        def fail():
            assert not session.in_transaction()
            raise TimeoutError('sensitive provider detail')
        monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fail)
        with pytest.raises(HTTPException) as error:
            main.refresh_aws_region_catalog(session)
        assert error.value.status_code == 502 and 'sensitive' not in error.value.detail
        snapshot = main.get_aws_region_catalog(session)
        assert snapshot['regions'] == [{'code':'us-east-1', 'name':'US East'}]
        assert snapshot['last_error_code'] == 'TIMEOUT' and snapshot['revision'] == 2
    assert [item[0] for item in events] == ['AWS_REGION_CATALOG_REFRESHED', 'AWS_REGION_CATALOG_REFRESH_FAILED']
    assert main.auth_route_requirement('/api/aws-connections/region-catalog/refresh', 'POST') == main.ConsoleRole.OPERATOR
    engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_refresh_preserves_snapshot_when_http_body_is_shorter_than_declared(monkeypatch, request, backend):
    from email.message import Message
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    class Response:
        def __init__(self, url):
            self.url = url
            self.headers = Message()
            self.headers.add_header('Content-Length', '100')
        def __enter__(self): return self
        def __exit__(self, *_args): return False
        def geturl(self): return self.url
        def read(self, _limit): return b'<html>incomplete</html>'
    class Opener:
        def open(self, request, timeout): return Response(request.full_url)
    monkeypatch.setattr(main.aws_region_catalog, 'build_opener', lambda *_args: Opener())
    with Session(engine) as session:
        with pytest.raises(HTTPException) as error:
            main.refresh_aws_region_catalog(session)
        assert error.value.status_code == 502
        snapshot = main.get_aws_region_catalog(session)
        assert snapshot['regions'] == [{'code':'us-east-1', 'name':'US East'}]
        assert snapshot['last_error_code'] == 'INVALID_RESPONSE' and snapshot['revision'] == 2
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('status, expected', [(401, 'ACCESS_DENIED'), (403, 'ACCESS_DENIED'),
    (429, 'UNAVAILABLE'), (503, 'UNAVAILABLE')])
@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_refresh_classifies_http_errors_without_exposing_provider_details(monkeypatch, request, status, expected, backend):
    from urllib.error import HTTPError
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    def fail():
        raise HTTPError('https://example.invalid/private', status, 'sensitive details', {}, None)
    monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fail)
    with Session(engine) as session:
        with pytest.raises(HTTPException) as error:
            main.refresh_aws_region_catalog(session)
        assert error.value.status_code == 502 and expected in error.value.detail
        assert 'sensitive' not in error.value.detail and 'example.invalid' not in error.value.detail
        snapshot = store.get(session.connection())
        assert snapshot['last_error_code'] == expected and snapshot['regions'][0]['code'] == 'us-east-1'
    if backend == 'sqlite':
        engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_refresh_classifies_incomplete_http_response_and_preserves_catalog(monkeypatch, request, backend):
    from http.client import IncompleteRead
    engine = (create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    def fail():
        raise IncompleteRead(b'sensitive partial response')
    monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fail)
    with Session(engine) as session:
        with pytest.raises(HTTPException) as error:
            main.refresh_aws_region_catalog(session)
        assert error.value.status_code == 502 and 'NETWORK' in error.value.detail
        assert 'sensitive' not in error.value.detail
        snapshot = store.get(session.connection())
        assert snapshot['last_error_code'] == 'NETWORK' and snapshot['regions'][0]['code'] == 'us-east-1'
    if backend == 'sqlite':
        engine.dispose()


def test_refresh_rejects_older_response_after_concurrent_publication(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection: store.install(connection)
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    with Session(engine) as session:
        def fetch():
            with engine.begin() as connection:
                assert store.publish(connection, revision=0, regions=[{'code':'us-east-1','name':'New'}],
                                     source='AWS_PUBLIC_REFERENCE')
            return [{'code':'sa-east-1','name':'Old'}]
        monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fetch)
        with pytest.raises(HTTPException) as error:
            main.refresh_aws_region_catalog(session)
        assert error.value.status_code == 409
        assert main.get_aws_region_catalog(session)['regions'][0]['name'] == 'New'
    engine.dispose()
