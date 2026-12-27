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


def test_global_slot_waits_for_every_oci_receipt_across_restart(inventory, monkeypatch):
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a,**kw: dict(payload=observation()))
    settings=m.runtime_settings(db)
    def reserve(records):
        data=request_for(source,records)
        data.max_bytes=12
        scope=m.preview_prioritized_wave_import(source.id,data,session=db)['express']['scope']
        return m.express_import.reserve(db,source.id,data,actor_id=1,scope=scope)
    run=reserve(objects[:3])
    other=reserve(objects[3:4])
    wave=sequence.advance(db,run,settings)
    db.commit()
    assert wave and objects[0].wave_id==objects[1].wave_id==wave.id
    assert objects[2].wave_id is None and not sequence.advance(db,other,settings)
    wave.status='COMPLETED'
    for obj in objects[:2]:
        obj.state='TRANSFERRED'
        obj.transferred_at=AT
        obj.transfer_progress_bytes=obj.size_bytes
        obj.delivery_integrity_algorithm='SHA256'
        obj.delivery_integrity_verified_at=AT
        obj.delivery_integrity_status='OCI_ACCEPTED'
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state='TRANSFERRED', transferred_at=AT))
    objects[0].delivery_integrity_checksum='A'*43+'='
    db.commit()
    db.expire_all()
    assert not sequence.advance(db,run,settings)
    assert not sequence.advance(db,other,settings)
    assert objects[2].wave_id is None
    objects[1].delivery_integrity_checksum='A'*43+'='
    db.commit()
    assert not sequence.advance(db,run,settings)
    db.commit()
    second=sequence.advance(db,run,settings)
    assert second and second.id!=wave.id and objects[2].wave_id==second.id


@pytest.mark.parametrize('tier', ['STANDARD', 'DEEP_ARCHIVE'])
def test_copy_deadline_restarts_do_not_renew_and_revocation_stops_it(inventory, monkeypatch, tier):
    from datetime import timedelta
    from app import express_import_sequence as sequence, express_import_authority as auth
    from test_express_admission import observation, AT
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a,**kw: dict(payload=observation()))
    obj=objects[0]
    obj.storage_class=tier
    db.commit()
    data=request_for(source,[obj])
    scope=m.preview_prioritized_wave_import(source.id,data,session=db)['express']['scope']
    run=m.express_import.reserve(db,source.id,data,actor_id=1,scope=scope)
    wave=sequence.advance(db,run,m.runtime_settings(db))
    db.commit()
    assert db.scalar(m.select(m.express_priority.requires_window(wave.id)))
    assert db.scalar(m.select(m.Wave.id).where(m.Wave.id==wave.id,m.express_priority.ordinary(m.Wave.id))) is None
    obj.restored_at=AT+timedelta(days=2)
    obj.state='RESTORED'
    wave.status='RESTORED'
    db.commit()
    at=m.utc_timestamp(obj.restored_at)
    expires=at+timedelta(hours=1)
    if tier=='DEEP_ARCHIVE':
        assert not auth.bind(db,wave,obj,at)
        expires=at+timedelta(hours=75)
        obj.restore_expires_at=expires
    assert m.enqueue_available_transfer_objects(db,wave,at)==1
    db.commit()
    db.expire_all()
    assert auth.authority(db,wave,obj,at,lock=True)==expires
    assert not auth.bind(db,wave,obj,expires)
    assert not auth.authority(db,wave,obj,expires)
    p=m.express_import
    db.execute(p.approvals.update().where(p.approvals.c.run_id==run.id).values(revoked_at=at))
    db.commit()
    assert not auth.authority(db,wave,obj,at)


@pytest.mark.parametrize('tier', ['STANDARD', 'DEEP_ARCHIVE'])
def test_controller_releases_only_authorized_wave_once(inventory, monkeypatch, tier):
    from app import express_import_sequence as sequence, real_worker as worker
    from test_express_priority import snapshot
    db, source, objects = inventory
    source.migration_project = m.MigrationProject(name='test-project')
    for obj in objects[:2]:
        obj.storage_class, obj.etag = tier, 'test'
    db.add(m.RuntimeLaneControlState(id=1, approved_workers=1, effective_worker_cap=1))
    db.commit()
    data = request_for(source, objects[:2])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    monkeypatch.setattr(m.express_priority, 'published', lambda *_a, **kw: snapshot(m.utcnow()))
    settings = m.runtime_settings(db)
    wave = sequence.advance(db, run, settings)
    db.commit()
    assert wave is not None
    monkeypatch.setattr(m, 'global_restore_expiry_preflight', lambda *a, **kw: dict(safe=True, candidate_bytes=12))
    if tier == 'DEEP_ARCHIVE':
        with monkeypatch.context() as hold:
            hold.setattr(m.express_priority, 'published', lambda *_a, **kw: None)
            assert worker.release_dynamic_restore_horizon(db, settings) == 0
            assert not db.query(m.Task).filter_by(wave_id=wave.id).count()
    worker.release_dynamic_restore_horizon(db, settings)
    worker.release_dynamic_restore_horizon(db, settings)
    task = db.query(m.Task).filter_by(wave_id=wave.id).one()
    assert task.kind == ('PREPARE_STANDARD' if tier == 'STANDARD' else 'SUBMIT_BATCH_RESTORE')
    if tier == 'STANDARD':
        assert db.scalar(m.select(m.Task.id).where(m.Task.id == task.id,
            m.express_priority.standard_preparable(m.Task.wave_id, db))) == task.id
    assert not wave.batch_job_id


def test_reservation_rechecks_version_before_writing(inventory):
    db, source, objects = inventory
    data = request_for(source, objects[:2])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    objects[1].version_id = 'changed'
    db.commit()
    with pytest.raises(HTTPException, match='P0_SELECTION_CHANGED'):
        m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    assert not db.query(m.ImportPipelineItem).count()
