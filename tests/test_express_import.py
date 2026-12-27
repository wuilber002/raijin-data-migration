"""Continuous P0 contract, isolated from AWS and OCI."""
import pytest
from fastapi import HTTPException
from app import main as m
from test_restored_transfer_priority import session
from test_wave_configurations import inventory


def request_for(source, objects):
    return m.PrioritizedWaveImport(
        content='\n'.join(f's3://{source.s3_bucket}/{obj.object_key}' for obj in objects),
        pipeline_priority=0, max_bytes=10**12, restore_days=3, restore_tier='STANDARD',
        transfer_release_policy='AS_OBJECTS_AVAILABLE')


def test_preview_binds_current_versions_and_route(inventory):
    db, source, objects = inventory
    a, b = objects[:2]
    a.version_id = 'version-1'
    db.commit()
    data = request_for(source, [a, b, a])

    def preview():
        return m.preview_prioritized_wave_import(source.id, data, session=db)

    first = preview()
    assert first['duplicates_ignored'] == 1
    assert first['express']['restore_objects'] == 2
    assert first['express']['restore_bytes'] == 12
    assert first['express']['examples'][0]['version'] == 'version-1'
    assert first['express']['scope']
    a.version_id = 'version-2'
    db.flush()
    second = preview()
    assert second['express']['scope'] != first['express']['scope']
    source.destination_bucket = 'changed'
    assert preview()['express']['scope'] != second['express']['scope']
    source.destination_prefix = 'changed'
    with pytest.raises(HTTPException, match='P0_ROUTE_CHANGED'):
        preview()
    source.destination_prefix = ''
    data.content += '\ns3://config-bucket/absent'
    assert preview()['express']['scope'] is None
    assert a.wave_id is None and b.wave_id is None


def test_mixed_preview_uses_archive_status(inventory):
    db, source, objects = inventory
    a, b = objects[:2]
    a.storage_class = b.storage_class = 'INTELLIGENT_TIERING'
    a.archive_status = 'DEEP_ARCHIVE_ACCESS'
    db.commit()
    result = m.preview_prioritized_wave_import(source.id, request_for(source, [a,b]), session=db)
    assert result['objects'] == 2 and result['express']['restore_objects'] == 1


def test_reserve_beside_active_import_isolated_from_fifo(inventory):
    from test_wave_configurations import imported
    db, source, objects = inventory
    normal, _ = imported(db, source, objects[2:5])
    data = request_for(source, objects[:2])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    db.commit()
    assert m.wave_configurations.predecessor(db, run) is None
    assert not m.wave_configurations.admit_run(db, run)
    config = m.wave_configurations.configuration_for_run(db, run)
    info = m.wave_configurations.describe(db, config, source)
    assert not info['can_edit'] and not info['can_delete']
    assert db.query(m.ImportPipelineItem).filter_by(pipeline_run_id=run.id).count() == 2
    assert not db.query(m.Wave).filter_by(pipeline_run_id=run.id).count()
    assert normal.status != 'HISTORICAL'
    with pytest.raises(HTTPException):
        m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    db.rollback()


def test_reservation_rechecks_version_before_writing(inventory):
    db, source, objects = inventory
    data = request_for(source, objects[:2])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    objects[1].version_id = 'changed'
    db.commit()
    with pytest.raises(HTTPException, match='P0_SELECTION_CHANGED'):
        m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    assert not db.query(m.ImportPipelineItem).count()
