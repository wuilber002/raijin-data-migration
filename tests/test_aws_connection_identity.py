from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from botocore.exceptions import ClientError

from app import main
from test_maintenance_http import client_for, http_runtime
from fastapi.testclient import TestClient


class Session:
    def __init__(self, regions):
        self.regions = regions
        self.rolled_back = False

    def scalars(self, query):
        return self.regions

    def rollback(self):
        self.rolled_back = True


def setup_probe(monkeypatch, region_names=('us-east-1',)):
    connection = SimpleNamespace(archived_at=None, secret_ocid='not-for-output', aws_account_id='123456789012')
    regions = [SimpleNamespace(aws_region=name) for name in region_names]
    session = Session(regions)
    monkeypatch.setattr(main, 'connection_or_404', lambda *_: connection)
    monkeypatch.setattr(main, 'regional_endpoint_configuration', lambda region: {'region': region.aws_region})
    monkeypatch.setattr(main, 'aws_client_options_from_endpoint_configuration', lambda *_: {})
    monkeypatch.setattr(main, 'aws_secret_payload', lambda _: {'aws_account_id': connection.aws_account_id,
        'access_key_id': 'access-sensitive', 'secret_access_key': 'secret-sensitive'})
    return session


def test_identity_uses_sts_only_and_reports_each_region(monkeypatch):
    session = setup_probe(monkeypatch, ('us-east-1', 'sa-east-1'))
    calls = []
    def audited_session(**kwargs):
        assert session.rolled_back
        def client(service, **options):
            assert service == 'sts'
            calls.append(kwargs['region_name'])
            return SimpleNamespace(get_caller_identity=lambda: {'Account': '123456789012', 'Arn': 'private-arn'})
        return SimpleNamespace(client=client)
    monkeypatch.setattr(main, 'audited_session', audited_session)
    result = main.test_aws_connection_identity(2, session)
    assert calls == ['us-east-1', 'sa-east-1']
    assert result == {'status': 'VALID', 'regions': [
        {'region': 'us-east-1', 'status': 'VALID'}, {'region': 'sa-east-1', 'status': 'VALID'}]}


def test_invalid_credential_code_is_safe_and_does_not_clear_blocks(monkeypatch):
    session = setup_probe(monkeypatch)
    def fail():
        raise ClientError({'Error': {'Code': 'InvalidClientTokenId', 'Message': 'secret-sensitive'},
            'ResponseMetadata': {'RequestId': 'request-123'}}, 'GetCallerIdentity')
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs:
        SimpleNamespace(client=lambda *a, **kw: SimpleNamespace(get_caller_identity=fail)))
    result = main.test_aws_connection_identity(2, session)
    assert result['regions'][0]['reason'] == 'InvalidClientTokenId'
    assert result['regions'][0]['aws_message'] == '[REMOVIDO]'
    assert result['regions'][0]['aws_request_id'] == 'request-123'
    assert 'secret-sensitive' not in str(result)


def test_aws_message_is_preserved_for_administrator(monkeypatch):
    session = setup_probe(monkeypatch)
    message = 'User is not authorized to perform sts:GetCallerIdentity on this resource.'
    def fail():
        raise ClientError({'Error': {'Code': 'AccessDenied', 'Message': message},
            'ResponseMetadata': {'RequestId': 'request-456'}}, 'GetCallerIdentity')
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs:
        SimpleNamespace(client=lambda *a, **kw: SimpleNamespace(get_caller_identity=fail)))
    result = main.test_aws_connection_identity(2, session)
    assert result['regions'][0]['aws_message'] == message
    assert result['regions'][0]['aws_message_truncated'] is False


def test_non_aws_exception_text_is_never_presented_as_aws_message(monkeypatch):
    session = setup_probe(monkeypatch)
    def fail():
        raise RuntimeError('private internal endpoint and credentials')
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs:
        SimpleNamespace(client=lambda *a, **kw: SimpleNamespace(get_caller_identity=fail)))
    result = main.test_aws_connection_identity(2, session)
    assert result['regions'][0]['reason'] == 'IDENTITY_CHECK_FAILED'
    assert 'private internal' not in str(result) and 'aws_message' not in result['regions'][0]


def test_no_profile_never_uses_default_or_public_fallback(monkeypatch):
    session = setup_probe(monkeypatch, ())
    monkeypatch.setattr(main, 'aws_secret_payload', lambda _: pytest.fail('unexpected secret access'))
    with pytest.raises(HTTPException) as error:
        main.test_aws_connection_identity(2, session)
    assert error.value.status_code == 409


def test_mismatched_account_never_reported_as_valid(monkeypatch):
    session = setup_probe(monkeypatch)
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs: SimpleNamespace(client=lambda *a, **kw:
        SimpleNamespace(get_caller_identity=lambda: {'Account': '000000000000'})))
    result = main.test_aws_connection_identity(2, session)
    assert result['status'] == 'FAILED' and result['regions'][0]['status'] == 'ACCOUNT_MISMATCH'


def test_secret_failure_is_sanitized(monkeypatch):
    session = setup_probe(monkeypatch)
    def fail(_):
        raise RuntimeError('secret-sensitive')
    monkeypatch.setattr(main, 'aws_secret_payload', fail)
    assert main.test_aws_connection_identity(2, session) == {
        'status': 'FAILED', 'reason': 'SECRET_UNAVAILABLE', 'regions': []}


def test_time_budget_never_marks_unchecked_regions_valid(monkeypatch):
    session = setup_probe(monkeypatch, ('us-east-1', 'sa-east-1'))
    clock = iter((0, 0, 46))
    monkeypatch.setattr(main.time, 'monotonic', lambda: next(clock))
    monkeypatch.setattr(main, 'audited_session', lambda **kwargs: SimpleNamespace(client=lambda *a, **kw:
        SimpleNamespace(get_caller_identity=lambda: {'Account': '123456789012'})))
    result = main.test_aws_connection_identity(2, session)
    assert result['status'] == 'FAILED'
    assert result['regions'][1] == {'region': 'sa-east-1', 'status': 'NOT_TESTED', 'reason': 'TIME_LIMIT'}


def test_identity_http_requires_operator_and_csrf_before_provider_access(http_runtime, monkeypatch):
    calls = []
    monkeypatch.setattr(main, 'connection_or_404', lambda *_: calls.append('called'))
    path = '/api/aws-connections/2/test-identity'
    assert TestClient(main.app).post(path).status_code == 401
    assert client_for('VIEWER').post(path).status_code == 403
    assert client_for('OPERATOR').post(path, headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert client_for('ADMIN').post(path, headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert calls == []
