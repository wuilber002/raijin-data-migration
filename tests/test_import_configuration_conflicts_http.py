"""Actual HTTP admission, retry exhaustion response and transaction rollback."""
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError

from app import main as m, maintenance
from test_maintenance_http import http_runtime, client_for, attach_import_route


@pytest.fixture
def http_import(http_runtime, monkeypatch):
    monkeypatch.setattr(m, 'release_dynamic_restore_horizon', lambda *_: pytest.fail('Global scheduling on HTTP creation'))
    with m.SessionLocal() as current:
        source = m.Source(name='http-import', s3_bucket='http-import', aws_region='us-east-1', destination_bucket='target')
        attach_import_route(source)
        current.add(source)
        current.flush()
        current.add_all(m.ObjectRecord(source_id=source.id, object_key=f'key-{i}', size_bytes=1,
                                      storage_class='DEEP_ARCHIVE', state=m.ObjectState.DISCOVERED) for i in range(3))
        current.commit()
        return source.id, dict(content='\n'.join(f's3://http-import/key-{i}' for i in range(3)),
                               max_bytes=100, restore_days=3, restore_tier='BULK')


def test_auth_csrf_and_maintenance_reject_before_any_creation_attempt(http_import, http_runtime, monkeypatch):
    source_id, body = http_import
    path = f'/api/sources/{source_id}/waves/import-pipeline'
    monkeypatch.setattr(m, '_create_import_continuous_pipeline_once', lambda *_: pytest.fail('Creation was not admitted'))
    assert TestClient(m.app).post(path, json=body).status_code == 401
    assert client_for('VIEWER').post(path, json=body).status_code == 403
    assert client_for('OPERATOR').post(path, json=body, headers={'x-raijin-csrf-token':'wrong'}).status_code == 403
    maintenance.enter(http_runtime[0], actor='test', reason='No new imports')
    assert client_for('OPERATOR').post(path, json=body).status_code == 423


@pytest.mark.parametrize('exhaust', [False, True])
def test_http_conflicts_produce_one_committed_creation_or_explicit_rejection(http_import, monkeypatch, exhaust):
    source_id, body = http_import
    real = m.materialize_dynamic_pipeline_horizon
    attempts, delays = [], []
    def materialize(current, *args, **kwargs):
        attempts.append(1)
        if exhaust or len(attempts) == 1:
            error = DBAPIError('local test', {}, Exception('local conflict'))
            error.orig = SimpleNamespace(sqlstate='40P01')
            raise error
        return real(current, *args, **kwargs)
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', materialize)
    monkeypatch.setattr(m.time, 'sleep', delays.append)
    response = client_for('OPERATOR').post(f'/api/sources/{source_id}/waves/import-pipeline', json=body)
    if exhaust:
        assert response.status_code == 409, response.text
        assert response.headers['X-Raijin-Error-Code'] == 'SOURCE_CONFIGURATION_BUSY'
        assert '3 tentativas' in response.json()['detail']
        assert len(attempts) == 3 and delays == [0.2, 0.5]
    else:
        assert response.status_code == 201, response.text
        assert response.json()['objects'] == 3
        assert len(attempts) == 2 and delays == [0.2]
    with m.SessionLocal() as current:
        assert current.scalar(select(func.count(m.WaveCreationConfiguration.id))) == (0 if exhaust else 1)
        assert current.scalar(select(func.count(m.ImportPipelineItem.id))) == (0 if exhaust else 3)
        assert current.scalar(select(func.count(m.Task.id))) == 0
