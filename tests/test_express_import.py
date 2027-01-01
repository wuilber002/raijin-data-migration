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


@pytest.mark.parametrize("tier,count", [
    ("DEEP_ARCHIVE", 10001), ("STANDARD", 10000), ("STANDARD", 10001)])
def test_bulk_txt_crosses_ten_thousand_without_losing_tail(inventory, monkeypatch, tier, count):
    from sqlalchemy import insert
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, history = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    if tier == "STANDARD":
        prior = m.Wave(source_id=source.id, name="prior", max_bytes=100, status="COMPLETED",
                       restore_days=3, restore_tier="BULK")
        db.add(prior)
        db.flush()
        for obj in history:
            obj.wave_id, obj.state, obj.transferred_at = prior.id, "TRANSFERRED", AT
            obj.storage_class, obj.transfer_elapsed_seconds = tier, 0.25
            db.add(m.TransferQueueItem(source_id=source.id, wave_id=prior.id, object_id=obj.id,
                size_bytes=obj.size_bytes, state="TRANSFERRED", transferred_at=AT))
    keys = [f'bulk/{i:05d}' for i in range(count)]
    db.execute(insert(m.ObjectRecord), [
        dict(source_id=source.id, object_key=key, size_bytes=6,
             storage_class=tier, state=m.ObjectState.DISCOVERED) for key in keys])
    db.commit()
    data = m.PrioritizedWaveImport(
        content='\n'.join(f's3://{source.s3_bucket}/{key}' for key in keys),
        pipeline_priority=0, max_bytes=10**12, restore_days=3, restore_tier='BULK',
        transfer_release_policy='AS_OBJECTS_AVAILABLE')
    preview = m.preview_prioritized_wave_import(source.id, data, session=db)
    assert preview['estimated_waves'] == (1 if count == 10000 else 2)
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=preview['express']['scope'])
    db.commit()
    wave = sequence.advance(db, run, m.runtime_settings(db))
    db.commit()
    assert wave and wave.restore_tier == 'BULK'
    items = db.query(m.ImportPipelineItem).filter_by(pipeline_run_id=run.id)
    assert items.filter_by(wave_id=wave.id).count() == 10000
    if count == 10000:
        assert not items.filter_by(wave_id=None).count()
        return
    assert items.filter_by(wave_id=None).one().object_id == db.query(m.ObjectRecord).filter_by(
        source_id=source.id, object_key=keys[-1]).one().id


def test_five_tb_waits_for_capacity_and_each_receipt(inventory, monkeypatch):
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT, TB
    db, source, objects = inventory
    monkeypatch.setattr(m, "utcnow", lambda: AT)
    points = []
    monkeypatch.setattr(m.express_priority, "published", lambda *a, **kw: points[-1] if points else None)
    for obj in objects[:5]:
        obj.size_bytes = TB
    db.commit()
    data = request_for(source, objects[:5])
    data.restore_tier = "BULK"
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)["express"]["scope"]
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    settings = m.runtime_settings(db)
    db.commit()
    seen = set()
    for obj in objects[:5]:
        assert not sequence.advance(db, run, settings)
        points.append(dict(payload=observation()))
        wave = sequence.advance(db, run, settings)
        db.commit()
        assert wave and wave.id not in seen and obj.wave_id == wave.id
        seen.add(wave.id)
        assert db.query(m.ObjectRecord).filter_by(wave_id=wave.id).count() == 1
        wave.status = "COMPLETED"
        obj.state, obj.transferred_at, obj.transfer_progress_bytes = "TRANSFERRED", AT, TB
        db.commit()
        db.expire_all()
        assert not sequence.advance(db, run, settings)
        obj.delivery_integrity_status, obj.delivery_integrity_verified_at = "OCI_ACCEPTED", AT
        obj.delivery_integrity_algorithm, obj.delivery_integrity_checksum = "SHA256", "A"*43 + "="
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=TB, state="TRANSFERRED", transferred_at=AT))
        db.commit()
        assert not sequence.advance(db, run, settings)
        db.commit()
        points.clear()
    assert run.status == "COMPLETED"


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
    assert m.pause_wave(wave.id, db)['status'] == 'PAUSED'
    assert m.resume_wave(wave.id, db)['status'] == 'RESTORE_SCHEDULED'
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
    source.migration_project = m.MigrationProject(name='capacity')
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
    assert m.express_priority.protect_restores(db)
    from app import express_admission
    monkeypatch.setattr(m, 'utcnow', lambda: at)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: None)
    ordinary = m.Wave(restore_days=3)
    decision = express_admission.preflight(db, ordinary, 1, False)
    assert decision.reason == ('UNKNOWN_BUDGET' if tier == 'STANDARD' else 'NO_EXPRESS')
    if tier == 'STANDARD':
        from types import SimpleNamespace
        from app import express_dispatch_control
        stale = SimpleNamespace(job_id=1, source_id=source.id, project_id=source.migration_project_id)
        monkeypatch.setattr(express_dispatch_control, 'artifact', lambda *_: stale)
        monkeypatch.setattr(express_dispatch_control, 'active_window', lambda *_: None)
        assert express_admission.preflight(db, ordinary, 1, False).reason == 'UNKNOWN_BUDGET'
    assert not auth.bind(db,wave,obj,expires)
    assert not auth.authority(db,wave,obj,expires)
    p=m.express_import
    db.execute(p.approvals.update().where(p.approvals.c.run_id==run.id).values(revoked_at=at))
    db.commit()
    assert not auth.authority(db,wave,obj,at)
    assert express_admission.preflight(db, ordinary, 1, False).reason == 'NO_EXPRESS'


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


def test_admin_confirmation_and_revocation(inventory):
    from types import SimpleNamespace
    db, source, objects = inventory
    a, b = objects[:2]
    a.etag = b.etag = 'tag'
    a.size_bytes = 10**12 + 1
    db.commit()
    payload = request_for(source, [a, b])
    scope = m.preview_prioritized_wave_import(source.id, payload, session=db)['express']['scope']
    payload.approved_import_scope = scope
    request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role=m.ConsoleRole.OPERATOR)))
    with pytest.raises(HTTPException, match='EXPRESS_ADMIN_REQUIRED'):
        m.create_import_continuous_pipeline(source.id, payload, db, request)
    request.state.console_principal['role'] = m.ConsoleRole.ADMIN
    result = m.create_import_continuous_pipeline(source.id, payload, db, request)
    run_id = result['pipeline_run_id']
    run = db.get(m.DynamicPipelineRun, run_id)
    p = m.express_import
    assert not db.query(m.Task).count() and not db.query(m.Wave).count()
    db.execute(p.approvals.update().values(hold_reason='RISK_APPROVAL_REQUIRED'))
    info = p.controls(db, {run_id:run}, True)[run_id]['express_import']
    assert 'scope' not in p.controls(db, {run_id:run}, False)[run_id]['express_import']
    with pytest.raises(HTTPException, match='P0_SELECTION_CHANGED'):
        p.change(db, source.id, run_id, 'accept-risk', dict(scope=scope, token='wrong', accept_expiry=True), 1)
    p.change(db, source.id, run_id, 'accept-risk', dict(scope=scope, token=info['risk']['token'], accept_expiry=True), 1)
    assert db.scalar(m.select(p.approvals.c.risk_actor)) == 1
    m.control_express_import(source.id, run_id, 'revoke', dict(scope=scope), request, db)
    assert db.scalar(m.select(p.approvals.c.revoked_by)) == 1


def test_reservation_rechecks_version_before_writing(inventory):
    db, source, objects = inventory
    data = request_for(source, objects[:2])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    objects[1].version_id = 'changed'
    db.commit()
    with pytest.raises(HTTPException, match='P0_SELECTION_CHANGED'):
        m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    assert not db.query(m.ImportPipelineItem).count()
@pytest.mark.parametrize('prefixes', [None, ['s3://config-bucket/group/']])
def test_dynamic_p0_reserves_only_confirmed_scope(inventory, monkeypatch, prefixes):
    from types import SimpleNamespace
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, objects = inventory
    for obj in objects:
        obj.etag = 'version-tag'
    objects[0].object_key = 'group/one'
    if prefixes:
        objects[0].size_bytes = 0
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'ui_build', lambda: 'a' * 40)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='STANDARD', pipeline_priority=0,
        prefixes=prefixes, express_scope='PREFIXES' if prefixes else 'SOURCE', approved_destination='target')
    with pytest.raises(HTTPException, match='EXPRESS_ADMIN_REQUIRED'):
        m.create_dynamic_waves(source.id, payload, db)
    request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role=m.ConsoleRole.ADMIN)))
    result = m.create_dynamic_waves(source.id, payload, db, request)
    run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    assert run.planner_version == m.express_import.PLANNER
    assert not db.query(m.ImportPipelineItem).count()
    ordinary = db.query(m.ObjectRecord).filter(*m.express_import.ordinary_exclusions(db, source.id))
    assert ordinary.count() == (11 if prefixes else 0)
    settings = m.runtime_settings(db)
    source.discovery_generation += 1
    db.flush()
    assert sequence.advance(db, run, settings) is None
    assert not db.query(m.ImportPipelineItem).count()
    source.discovery_generation -= 1
    db.flush()
    wave = sequence.advance(db, run, settings)
    assert wave and wave.planner_mode == 'P0_IMPORT'
    db.flush()
    assert objects[0].wave_id == wave.id
    assert db.query(m.ImportPipelineItem).count() == (1 if prefixes else len(objects))
    assert not sequence.advance(db, run, settings)


def test_dynamic_p0_resumes_reservations_and_spans_internal_pages(inventory, monkeypatch):
    from types import SimpleNamespace
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, objects = inventory
    for obj in objects:
        obj.etag = 'tag'
    db.add_all([m.ObjectRecord(source_id=source.id, object_key=f'archive/{i}', etag='tag',
        size_bytes=20, storage_class='DEEP_ARCHIVE', state='DISCOVERED') for i in range(491)])
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'ui_build', lambda: 'a' * 40)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', pipeline_priority=0,
        express_scope='SOURCE', approved_destination='target')
    request = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role=m.ConsoleRole.ADMIN)))
    result = m.create_dynamic_waves(source.id, payload, db, request)
    run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    for n in (250, 500):
        assert sequence.advance(db, run, m.runtime_settings(db)) is None
        db.commit()
        db.expire_all()
        assert db.query(m.ImportPipelineItem).count() == n
        if n == 250:
            from app import wave_configuration_totals as totals
            cfg = m.wave_configurations.configuration_for_run(db, run)
            import json
            cfg.parameters_json = json.dumps({**json.loads(cfg.parameters_json),
                totals.KEY: totals.snapshot(250, 5000)})
            db.commit()
            assert totals.persisted_for_page([cfg])[cfg.id]['objects'] is None
            result = totals.calculate(db, source.id, cfg.id, background=True)
            assert (result['objects'], result['size_bytes']) == (503, 12 * 6 + 491 * 20)
            assert totals.persisted_for_page([cfg])[cfg.id]['objects'] == 503
            db.commit()
    wave = sequence.advance(db, run, m.runtime_settings(db))
    db.commit()
    assert wave.restore_tier == 'BULK'
    assert db.query(m.ObjectRecord).filter_by(wave_id=wave.id).count() == 503


def test_p0_history_is_profiled_and_limits_copy_window(inventory, monkeypatch):
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    previous = m.Wave(source_id=source.id, name='previous', max_bytes=100, status='COMPLETED',
                      restore_days=3, restore_tier='BULK')
    db.add(previous)
    db.flush()
    for obj, seconds in zip(objects, (2, 3, 4, 1900, 3000)):
        obj.wave_id, obj.state, obj.transferred_at = previous.id, 'TRANSFERRED', AT
        obj.transfer_elapsed_seconds = seconds
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=previous.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state='TRANSFERRED', transferred_at=AT))
    for obj in objects[5:7]:
        obj.storage_class = 'STANDARD'
    db.commit()
    data = request_for(source, objects[5:7])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    db.commit()
    wave = sequence.advance(db, run, m.runtime_settings(db))
    assert run.historical_samples == 5 and wave.predicted_transfer_seconds == 1900
    assert objects[5].wave_id == wave.id and objects[6].wave_id is None


def test_p0_page_assignment_keeps_individual_estimates(inventory, monkeypatch):
    from app import express_import_sequence as sequence
    from test_express_admission import observation, AT
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    monkeypatch.setattr(m.express_import, 'RESERVE_PAGE', 2)
    monkeypatch.setattr(m, 'predict_size_transfer_seconds', lambda size, *_: (size + 0.5, 0))
    chosen = [objects[2], objects[0], objects[1]]
    for obj, size in zip(chosen, [15, 2, 77]):
        obj.size_bytes = size
    db.commit()
    data = request_for(source, chosen)
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = m.express_import.reserve(db, source.id, data, actor_id=1, scope=scope)
    db.commit()
    wave = sequence.advance(db, run, m.runtime_settings(db))
    db.commit()
    db.expire_all()
    assert wave.predicted_transfer_seconds == 95.5
    assert [obj.planned_transfer_seconds for obj in chosen] == [15.5, 2.5, 77.5]
    assert all(obj.wave_id == wave.id and obj.state == 'WAVE_ASSIGNED' for obj in chosen)
    assert objects[3].wave_id is None


def test_p0_cursor_wraps_for_late_eligible_object(inventory):
    from app import express_import_sequence as sequence
    db, source, objects = inventory
    for obj in objects:
        obj.etag = 'tag'
    first = objects[0]
    first.state = 'RESTORED'
    run = m.DynamicPipelineRun(source_id=source.id, planner_version=m.express_import.PLANNER,
        scheduled_restores=True, status='SCHEDULED', restore_days=3, restore_tier='BULK')
    db.add(run)
    db.commit()
    assert sequence.reserve_page(db, source, run, '', 250) is None
    db.commit()
    assert db.query(m.ImportPipelineItem).count() == 11
    first.state = 'DISCOVERED'
    db.commit()
    assert sequence.reserve_page(db, source, run, '', 250) is None
    db.commit()
    assert db.query(m.ImportPipelineItem).filter_by(sequence=12).one().object_id == first.id
    assert sequence.reserve_page(db, source, run, '', 250) == 'EMPTY'


def test_p0_prefixes_cannot_silently_expand():
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        m.DynamicWaveCreate(restore_days=3, restore_tier='STANDARD', pipeline_priority=0,
                            express_scope='PREFIXES', approved_destination='target')
