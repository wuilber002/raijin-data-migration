"""Authorization boundary for the public-region catalog using real middleware."""
import pytest
from fastapi.testclient import TestClient

from app import aws_region_catalog_store as store, main, maintenance
from test_maintenance_http import client_for, http_runtime


def test_source_edit_http_sanitizes_aws_error_and_preserves_source(http_runtime, monkeypatch):
    with main.SessionLocal() as session:
        account = main.AwsConnection(id=77, label='edit-http', secret_ocid='edit-http-secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(id=77, aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(id=77, name='source', s3_bucket='bucket', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=profile,
            destination_bucket='destination', destination_identity_copy=True)
        main.freeze_source_endpoint_configuration(source, account)
        session.add_all([source, main.OciBucketCache(id=77, bucket_ocid='edit-http-id', name='destination')])
        session.commit()
    def failed_probe(_source):
        raise RuntimeError('sensitive AWS provider detail')
    monkeypatch.setattr(main, 'precheck_source_aws_topology', failed_probe)
    response = client_for('OPERATOR').put('/api/sources/77', json={
        'name': 'changed', 's3_bucket': 'bucket', 'aws_connection_id': 77,
        'aws_connection_region_id': 77, 'destination_bucket': 'destination'})
    assert response.status_code == 422
    assert 'sensitive' not in response.text
    with main.SessionLocal() as session:
        assert session.get(main.Source, 77).name == 'source'


def test_catalog_refresh_requires_admin_and_csrf_before_network(http_runtime, monkeypatch):
    engine, _ = http_runtime
    with engine.begin() as connection:
        store.install(connection)
    calls = []
    def fetch():
        calls.append('catalog')
        return [{'code': 'us-east-1', 'name': 'US East'}]
    monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog', fetch)
    path = '/api/aws-connections/region-catalog/refresh'
    assert TestClient(main.app).post(path).status_code == 401
    assert client_for('VIEWER').post(path).status_code == 403
    assert client_for('OPERATOR').post(path).status_code == 403
    assert client_for('ADMIN').post(path, headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert calls == []
    response = client_for('ADMIN').post(path)
    assert response.status_code == 200 and response.json()['total'] == 1
    assert calls == ['catalog']


def test_source_revalidation_requires_operator_and_csrf_before_aws(http_runtime, monkeypatch):
    with main.SessionLocal() as session:
        account = main.AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        session.add_all([account, main.AwsConnectionRegion(id=1, aws_connection=account,
            aws_region='us-east-1', control_bucket='control', active=True),
            main.Source(id=1, name='source', s3_bucket='bucket', aws_region='us-east-1',
                aws_bucket_region='us-east-1', aws_connection=account, destination_bucket='destination')])
        session.commit()
    calls = []
    def probe(source):
        calls.append(source.s3_bucket)
        return {'bucket_region':'us-east-1', 'bucket_access_confirmed':True}
    monkeypatch.setattr(main, 'precheck_source_aws_topology', probe)
    path = '/api/sources/1/region-revalidate'
    assert TestClient(main.app).post(path).status_code == 401
    assert client_for('VIEWER').post(path).status_code == 403
    operator = client_for('OPERATOR')
    assert operator.post(path, headers={'x-raijin-csrf-token':'wrong'}).status_code == 403
    assert calls == []
    response = operator.post(path)
    assert response.status_code == 200 and response.json()['status'] == 'ALIGNED'
    assert response.json()['work_started'] is False and calls == ['bucket']


def test_region_registration_requires_admin_and_csrf(http_runtime):
    engine, _ = http_runtime
    with engine.begin() as connection:
        store.install(connection)
        assert store.publish(connection, revision=0, regions=[{'code':'us-east-1', 'name':'US East'}],
                             source='AWS_PUBLIC_REFERENCE')
    with main.SessionLocal() as session:
        session.add(main.AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket=''))
        session.commit()
    path = '/api/aws-connections/1/regions'
    body = {'aws_region':'us-east-1', 'control_bucket':'regional-control', 'access_mode':'PUBLIC'}
    assert TestClient(main.app).post(path, json=body).status_code == 401
    assert client_for('VIEWER').post(path, json=body).status_code == 403
    assert client_for('OPERATOR').post(path, json=body).status_code == 403
    admin = client_for('ADMIN')
    assert admin.post(path, json=body, headers={'x-raijin-csrf-token':'wrong'}).status_code == 403
    with main.SessionLocal() as session:
        assert session.query(main.AwsConnectionRegion).count() == 0
    result = admin.post(path, json=body)
    assert result.status_code == 201 and result.json()['aws_region'] == 'us-east-1'


def test_revalidation_does_not_probe_aws_during_maintenance(http_runtime, monkeypatch):
    engine, _ = http_runtime
    calls = []
    monkeypatch.setattr(main, 'precheck_source_aws_topology', lambda source: calls.append(source))
    maintenance.enter(engine, actor='test', reason='test maintenance')
    response = client_for('OPERATOR').post('/api/sources/1/region-revalidate')
    assert response.status_code == 423
    assert calls == []


def test_source_region_cannot_be_changed_through_http(http_runtime, monkeypatch):
    with main.SessionLocal() as session:
        session.add(main.Source(id=1, name='source', s3_bucket='bucket', destination_bucket='destination',
            aws_region='us-east-1', aws_bucket_region='us-east-1'))
        session.commit()
    monkeypatch.setattr(main, 'precheck_source_aws_topology',
        lambda *_: pytest.fail('Tentativa de edição da região não deve consultar AWS'))
    response = client_for('OPERATOR').put('/api/sources/1', json={
        'name':'source', 's3_bucket':'bucket', 'destination_bucket':'destination',
        'aws_region':'sa-east-1'})
    assert response.status_code == 422
    with main.SessionLocal() as session:
        assert session.get(main.Source, 1).aws_region == 'us-east-1'


def test_source_edit_aws_failure_is_sanitized_and_rolls_back_over_http(http_runtime, monkeypatch):
    with main.SessionLocal() as session:
        connection = main.AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        region = main.AwsConnectionRegion(id=1, aws_connection=connection, aws_region='us-east-1',
            control_bucket='regional-control', active=True, s3_addressing_style='auto')
        source = main.Source(id=1, name='source', s3_bucket='bucket', destination_bucket='destination',
            aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=connection,
            aws_connection_region=region)
        main.freeze_source_endpoint_configuration(source, connection)
        session.add_all([source, main.OciBucketCache(id=1, bucket_ocid='destination-id', name='destination')])
        session.commit()
    def fail(_probe):
        raise RuntimeError('sensitive-provider-information')
    monkeypatch.setattr(main, 'precheck_source_aws_topology', fail)
    response = client_for('OPERATOR').put('/api/sources/1', json={
        'name':'changed', 's3_bucket':'bucket', 'destination_bucket':'destination', 'aws_connection_id':1})
    assert response.status_code == 422
    assert 'sensitive-provider-information' not in response.text
    with main.SessionLocal() as session:
        source = session.get(main.Source, 1)
        assert source.name == 'source' and source.aws_connection_region_id == 1
        assert source.aws_region == source.aws_bucket_region == 'us-east-1'
