import json

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select, func

from app import express_priority, incremental_pipeline as pipeline, main as m
from test_restored_transfer_priority import session
from test_wave_configurations import inventory


def request_body(**fields):
    values = dict(incremental=True, prefix_uri='s3://config-bucket/approved/',
                  storage_class='STANDARD', pipeline_priority=0, max_bytes=5*1024**4,
                  size_unit='TB', destination_bucket='target', destination_prefix='')
    return pipeline.Configuration(**(values | fields))


@pytest.fixture
def scope(inventory, monkeypatch):
    db, source, objects = inventory
    source.migration_project = m.MigrationProject(name='incremental')
    db.commit()
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    return db, source, objects


def test_disabled_by_default(inventory):
    db, source, _ = inventory
    with pytest.raises(HTTPException) as caught:
        m.create_incremental_pipeline(source.id, request_body(), db)
    assert caught.value.status_code == 409
    assert not db.scalar(select(m.WaveCreationConfiguration.id))


def test_empty_prefix_registration_is_inert_and_idempotent(scope):
    db, source, objects = scope
    first = m.create_incremental_pipeline(source.id, request_body(), db)
    assert first == m.create_incremental_pipeline(source.id, request_body(), db)
    config = db.get(m.WaveCreationConfiguration, first['configuration_id'])
    data = json.loads(config.parameters_json)
    assert data['approved_prefix'] == 'approved/' and data['pipeline_priority'] == 0
    assert data['approved_project'] == source.migration_project_id
    assert data['approved_connection'] == source.aws_connection_id
    listed = m.list_wave_configurations(source.id, None, 50, db, persisted_only=True)
    assert len(listed['items']) == 1
    assert listed['items'][0]['status'] == 'WAITING_FOR_FILES'
    assert not listed['items'][0]['can_edit']
    assert source.discovery_generation == 7 and all(not obj.wave_id for obj in objects)
    for model in (m.DynamicPipelineRun, m.Wave, m.Task, m.DiscoveryJob, m.TransferQueueItem):
        assert db.scalar(select(func.count()).select_from(model)) == 0


def test_prefix_and_destination_conflicts(scope):
    db, source, _ = scope
    source.s3_prefix = 'approved/'
    db.commit()
    def create(prefix, **fields):
        return m.create_incremental_pipeline(source.id, request_body(prefix_uri=prefix, **fields), db)
    root = 's3://config-bucket/approved/'
    create(root+'a/')
    for invalid in [root, root+'a/b/', root+'a%2F', 's3://other/approved/',
                    's3://config-bucket/other/', root+'partial', 's3://config-bucket/']:
        with pytest.raises(HTTPException):
            create(invalid)
        db.rollback()
    with pytest.raises(HTTPException):
        create(root+'b/', destination_bucket='changed')
    db.rollback()
    assert create(root+'b/')['status'] == pipeline.WAITING


def test_strict_opt_in():
    for invalid in [dict(incremental=False), dict(incremental=1), dict(storage_class='GLACIER'),
                    dict(pipeline_priority=False), dict(pipeline_priority=21),
                    dict(restore_tier='BULK'), dict(max_bytes=0)]:
        with pytest.raises(ValidationError):
            request_body(**invalid)


def test_route_requires_operator_and_legacy_pipeline_rejects_incremental_fields():
    role = m.auth_route_requirement('/api/sources/1/waves/incremental', 'POST')
    assert role == m.ConsoleRole.OPERATOR
    assert not m.auth_role_permits('VIEWER', role)
    assert m.auth_role_permits('OPERATOR', role)
    legacy = dict(restore_days=3, restore_tier='BULK')
    assert 'incremental' not in m.DynamicWaveCreate(**legacy).model_dump()
    for key in ('incremental', 'prefix_uri', 'pipeline_priority'):
        with pytest.raises(ValidationError):
            m.DynamicWaveCreate(**legacy, **{key: getattr(request_body(), key)})


def test_paused_project_blocks_registration(scope):
    db, source, _ = scope
    source.migration_project.status = 'PAUSED'
    db.commit()
    with pytest.raises(HTTPException) as caught:
        m.create_incremental_pipeline(source.id, request_body(), db)
    assert caught.value.status_code == 409
    assert not db.scalar(select(m.WaveCreationConfiguration.id))
