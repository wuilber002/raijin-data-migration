"""P0 progress is independent from dispatch authorization."""
from datetime import timedelta

from app import main as m, express_import as p, express_import_sequence as sequence, express_monitor as monitor
from test_restored_transfer_priority import session
from test_wave_configurations import inventory
from test_express_import import request_for
from test_express_admission import AT, observation


def test_monitor_tracks_only_confirmed_deliveries(inventory, monkeypatch):
    db, source, objects = inventory
    now = AT
    monkeypatch.setattr(m, 'utcnow', lambda: now)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    settings = m.runtime_settings(db)
    data = request_for(source, objects[:3])
    data.max_bytes = 12
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = p.reserve(db, source.id, data, actor_id=1, scope=scope)
    wave = sequence.advance(db, run, settings)
    db.commit()

    def read():
        return p.controls(db, {run.id: run}, False)[run.id]['express_import']['progress']

    assert monitor.advance(db.bind) == run.id
    first = read()
    assert first['active_wave'] == wave.id
    assert first['confirmed'] == 0
    assert first['capacity_bytes'] == 12
    assert first['remaining_waves'] == 2
    import json
    from app import diagnostic_evidence, express_decisions
    express_decisions.record(db, wave.id, 123, 'RESERVED', AT)
    m.record_event(db, 'DYNAMIC_RESTORE_RELEASED', 'private/object', wave_id=wave.id)
    db.flush()
    evidence = diagnostic_evidence.express_production(db)
    m.record_event(db, 'P0_PLAN_DECISION', '{"result":"HELD","key":"private/object"}')
    m.record_event(db, 'P0_PLAN_DECISION', 'broken')
    db.flush()
    plans = diagnostic_evidence.express_plans(db)
    assert plans['coverage']['invalid'] == 1
    plan = next(d for d in plans['decisions'] if d['result']=='PLANNED')
    assert plan['wave_id']==wave.id and plan['run_id']==run.id
    assert plan['stop']=='BYTE_LIMIT' and plan['selected_bytes']==12
    active = diagnostic_evidence.express_active_items(db)
    assert len(active['items'])==2 and active['items'][0]['queue_state'] is None
    assert 'private/object' not in json.dumps([plans, active], default=str)
    db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=objects[0].id,
        size_bytes=6, state='LEASED', lease_token='private-lease'))
    db.flush()
    from sqlalchemy import delete
    leases = diagnostic_evidence.active_leases(db)
    assert 'private-lease' not in json.dumps(leases, default=str)
    assert leases['rows'][0]['state']=='LEASED'
    db.execute(delete(m.TransferQueueItem).where(m.TransferQueueItem.wave_id==wave.id))
    assert evidence['runs'][0]['capacity_bytes'] == 12
    assert evidence['dispatch'][0]['reason'] == 'RESERVED'
    assert {row['kind'] for row in evidence['events']} >= {'DYNAMIC_RESTORE_RELEASED', 'P0_WAVE_MATERIALIZED'}
    encoded = json.dumps(evidence, default=str)
    assert 'private/object' not in encoded and scope not in encoded and objects[0].object_key not in encoded
    db.commit()
    assert monitor.advance(db.bind) is None
    for obj in objects[:2]:
        obj.state = 'TRANSFERRED'
        obj.transferred_at = AT
        obj.transfer_progress_bytes = obj.size_bytes
        obj.delivery_integrity_algorithm = 'SHA256'
        obj.delivery_integrity_verified_at = AT
        obj.delivery_integrity_status = 'OCI_ACCEPTED'
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state='TRANSFERRED', transferred_at=AT))
    objects[0].delivery_integrity_checksum = 'A'*43+'='
    db.commit()
    now += timedelta(seconds=40)
    assert read()['capacity_bytes'] is None
    assert monitor.advance(db.bind) == run.id
    partial = read()
    assert diagnostic_evidence.express_active_items(db)['items'][0]['queue_state']=='TRANSFERRED'
    assert partial['confirmed'] == 1 and partial['confirmed_bytes'] == 6
    assert partial['capacity_bytes'] is None
    assert partial['eta'] is None
    now += timedelta(seconds=61)
    assert read()['stale']
    cfg = db.query(m.WaveCreationConfiguration).filter_by(pipeline_run_id=run.id).one()
    cfg.revision += 1
    db.flush()
    assert 'progress' not in p.controls(db, {run.id: run}, False)[run.id]['express_import']


def test_completed_run_rebuilds_history_incrementally(inventory, monkeypatch):
    db, source, objects = inventory
    now = AT
    monkeypatch.setattr(m, 'utcnow', lambda: now)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    settings = m.runtime_settings(db)
    data = request_for(source, objects[:2])
    data.max_bytes = 6
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = p.reserve(db, source.id, data, actor_id=1, scope=scope)
    for obj in objects[:2]:
        wave = sequence.advance(db, run, settings)
        wave.status = 'COMPLETED'
        obj.state = 'TRANSFERRED'
        obj.transferred_at = AT
        obj.transfer_progress_bytes = obj.size_bytes
        obj.delivery_integrity_algorithm = 'SHA256'
        obj.delivery_integrity_verified_at = AT
        obj.delivery_integrity_status = 'OCI_ACCEPTED'
        obj.delivery_integrity_checksum = 'A'*43+'='
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state='TRANSFERRED', transferred_at=AT))
        db.commit()
        assert sequence.advance(db, run, settings) is None
        db.commit()
    assert run.status == 'COMPLETED'
    for i in (1, 2):
        now += timedelta(seconds=20)
        assert monitor.advance(db.bind) == run.id
        point = p.controls(db, {run.id: run}, False)[run.id]['express_import']['progress']
        assert point['catching_up'] == (i == 1)
        assert point['confirmed'] == i
        assert point['confirmed_bytes'] == 6*i
        assert point['remaining_waves'] == (None if i == 1 else 0)
    now += timedelta(seconds=90)
    assert monitor.advance(db.bind) is None


def test_global_owner_is_sampled_before_newer_waiting_run(inventory, monkeypatch):
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    def reserve(obj):
        data = request_for(source, [obj])
        scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
        return p.reserve(db, source.id, data, actor_id=1, scope=scope)
    active, waiting = reserve(objects[0]), reserve(objects[1])
    assert sequence.advance(db, active, m.runtime_settings(db))
    db.commit()
    assert monitor.advance(db.bind) == active.id
    assert monitor.advance(db.bind) == waiting.id
    info = p.controls(db, {waiting.id: waiting}, False)[waiting.id]['express_import']
    assert info['progress']['waiting_for_slot']
    assert monitor.advance(db.bind) is None


def test_eta_requires_recent_verified_progress_and_a_safe_lane(inventory, monkeypatch):
    db, source, objects = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    settings = m.runtime_settings(db)
    for obj in objects[:6]:
        obj.storage_class = 'STANDARD'
    db.commit()
    data = request_for(source, objects[:6])
    scope = m.preview_prioritized_wave_import(source.id, data, session=db)['express']['scope']
    run = p.reserve(db, source.id, data, actor_id=1, scope=scope)
    wave = sequence.advance(db, run, settings)
    wave.status = 'TRANSFER_DRAINING'
    wave.transfer_observed_started_at = AT - timedelta(seconds=150)
    for index, obj in enumerate(objects[:6]):
        if index < 5:
            obj.state = 'TRANSFERRED'
            obj.transferred_at = AT
            obj.transfer_progress_bytes = obj.size_bytes
            obj.delivery_integrity_algorithm = 'SHA256'
            obj.delivery_integrity_verified_at = AT
            obj.delivery_integrity_status = 'OCI_ACCEPTED'
            obj.delivery_integrity_checksum = 'A'*43+'='
        db.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state='TRANSFERRED' if index < 5 else 'READY',
            transferred_at=obj.transferred_at))
    db.commit()
    cfg = db.query(m.WaveCreationConfiguration).filter_by(pipeline_run_id=run.id).one()
    def measure():
        return monitor.measure(db, run, cfg, {}, AT)
    assert measure()['eta'] == (AT + timedelta(seconds=30)).isoformat()
    settings.max_throughput_mbps = 10
    assert measure()['capacity_reason'] == 'BANDWIDTH_LIMIT_CHANGED'
    settings.max_throughput_mbps = 1500
    monkeypatch.setattr(m.express_priority, 'risk_pending', lambda *a: True)
    point = measure()
    assert point['eta'] is None and point['capacity_reason'] == 'RESTORE_RISK'


def test_active_provider_evidence_is_scoped_sanitized_and_cleared(session):
    import json
    from test_aws_auth_blocker import connected
    source, wave, obj, item = connected(session)
    _, second, *_ = connected(session, 'another')
    for provider in ('aws', 'oci'):
        item.state = 'FAILED'
        item.priority_details_json = json.dumps({'last_transfer_error': {
            'message': 'private general exception', provider: {
                'operation': 'GetObject', 'request_id': 'req-42', 'error_code': 'AccessDenied',
                'provider_message': 'Access denied at https://example.org/private',
                'source_bucket': 'private-bucket', 'http_status': 403}}})
        session.commit()
        issues = monitor.operational_issues(session, wave.id)
        assert len(issues) == 1 and issues[0]['provider'] == provider.upper()
        assert issues[0]['request_id'] == 'req-42' and 'private' not in json.dumps(issues)
        if provider == 'aws':
            assert issues[0]['message'].startswith('Access denied') and issues[0]['limited']
        assert not monitor.operational_issues(session, second.id)
        item.state = 'TRANSFERRED'
        session.commit()
        assert not monitor.operational_issues(session, wave.id)
