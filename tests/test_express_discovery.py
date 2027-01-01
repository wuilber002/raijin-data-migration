from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
import pytest
from test_wave_configurations import inventory, session, m
from app import express_discovery as d, real_worker as w

NOW = datetime(2026, 12, 31, 12, tzinfo=timezone.utc)


def test_recurring_standard_resume(inventory, monkeypatch):
    from app import express_import as p, express_import_authority as auth, express_import_sequence as seq
    from test_express_admission import AT, observation
    db, source, records = inventory
    obj = records[0]
    obj.object_key, obj.storage_class, obj.etag = 'sample.bam', 'STANDARD', 'a'*32
    obj.size_bytes = 50 * 1024**3
    source.migration_project = m.MigrationProject(name='capacity')
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: AT)
    monkeypatch.setattr(m.express_priority, 'published', lambda *a, **kw: dict(payload=observation()))
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', extensions=['*.bam'],
        pipeline_priority=0, express_scope='SOURCE', approved_destination='target',
        discovery_schedule=dict(authorize_future_restores=True))
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1,role='ADMIN')))
    result = m.create_dynamic_waves(source.id, payload, db, admin)
    run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    settings = m.runtime_settings(db)
    wave = seq.advance(db, run, settings)
    db.commit()
    wave.status = 'TRANSFER_DRAINING'
    obj.restored_at, obj.state = AT, 'RESTORED'
    db.flush()
    assert m.enqueue_available_transfer_objects(db, wave, AT) == 1
    db.commit()
    later = AT + timedelta(days=2)
    assert auth.authority(db, wave, obj, later) == auth.PERSISTENT
    q = db.query(m.TransferQueueItem).one()
    obj.multipart_upload_id, obj.multipart_upload_marker = 'upload', 'marker'
    obj.multipart_part_size = obj.transfer_progress_bytes = 192 * 1024**2
    q.state = 'MULTIPART_RESUME'
    q.decision_reason = 'Express multipart window closed; delivery evidence preserved'
    db.execute(p.members.update().values(expires_at=AT + timedelta(hours=1)))
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: later)
    assert not auth.authority(db, wave, obj, later)
    seq.advance(db, run, settings)
    db.commit()
    assert auth.authority(db, wave, obj, later, lock=True) == auth.PERSISTENT
    assert db.scalar(m.select(m.TransferQueueItem.id).where(auth.scheduled(m.TransferQueueItem, later))) == q.id
    assert m.utc_timestamp(q.retry_at) == later
    assert obj.multipart_upload_id == 'upload' and obj.transfer_progress_bytes == 192 * 1024**2
    from app import diagnostic_evidence, express_monitor, express_decisions
    express_decisions.record(db, wave.id, q.id, 'UNAVAILABLE', AT)
    db.commit()
    cfg = m.wave_configurations.configuration_for_run(db, run)
    point = express_monitor.measure(db, run, cfg, {}, later)
    assert point['active']['authorization']['status'] == 'PERSISTENT'
    assert point['dispatch_probe_at'] == later.isoformat()
    assert 'dispatched_at' not in point
    evidence = diagnostic_evidence.express_active_items(db)['items'][0]
    assert evidence['authorization_status'] == 'PERSISTENT'
    assert evidence['authorization_end'] is None
    assert q.state == 'MULTIPART_RESUME' and q.lease_token is None
    seq.advance(db, run, settings)
    assert db.query(m.Event).filter_by(kind='P0_STANDARD_REVALIDATED').count() == 1
    obj.etag = 'changed'
    assert not auth.authority(db, wave, obj, later)
    obj.etag = 'a'*32
    db.execute(d.schedules.update().values(enabled=False))
    assert not auth.authority(db, wave, obj, later)
    db.execute(d.schedules.update().values(enabled=True))
    db.execute(p.approvals.update().values(revoked_at=later))
    assert not auth.authority(db, wave, obj, later)


def test_policy():
    clock = d.Schedule.model_validate_json('{"interval_hours":null,"at":"09:00","weekdays":[6],"authorize_future_restores":true}')
    assert clock.cron == '0 9 * * 0'
    assert d.Schedule.model_validate_json(clock.model_dump_json()) == clock
    plan = d.Schedule(cron='0 */6 * * *', authorize_future_restores=True)
    assert plan.following(NOW + timedelta(minutes=1), dispatched=True) == NOW + timedelta(hours=6, minutes=1)
    assert plan.following(NOW) == NOW + timedelta(hours=3)
    for expr in ['0 */3 * * *', '0 23,2 * * *', '0 3 31 2 *']:
        with pytest.raises(ValueError):
            d.Schedule(cron=expr, authorize_future_restores=True)
    assert d.Schedule(authorize_future_restores=True).following(NOW) == NOW + timedelta(days=1)
    assert d.Schedule(authorize_future_restores=True, interval_hours=None, at='09:00',
                      weekdays=[3]).following(NOW) == NOW + timedelta(days=7)
    for kwargs in [{}, dict(authorize_future_restores=False), dict(authorize_future_restores=True, at='00:00')]:
        with pytest.raises(ValueError):
            d.Schedule(**kwargs)


@pytest.mark.parametrize('invalidate', [False, True])
@pytest.mark.parametrize('limit', [1, 100])
def test_cycle(inventory, monkeypatch, invalidate, limit):
    monkeypatch.setattr(d, 'PAGE_LIMIT', limit)
    db, source, records = inventory
    records[0].object_key, records[1].object_key = 'a/existing.txt', 'b/existing.txt'
    db.commit()
    monkeypatch.setattr(m, 'utcnow', lambda: NOW)
    monkeypatch.setattr(w, 'ensure_discovery_job_active', lambda *a, **kw: None)
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', extensions=['*.bam'],
        prefixes=['s3://config-bucket/a/', 's3://config-bucket/b/'], pipeline_priority=0,
        express_scope='PREFIXES', approved_destination='target',
        discovery_schedule=dict(authorize_future_restores=True))
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1,role='ADMIN')))
    result = m.create_dynamic_waves(source.id, payload, db, admin)
    run = db.get(m.DynamicPipelineRun, result['pipeline_run_id'])
    run.status, run.completed_at = 'COMPLETED', NOW
    db.commit()
    d.tick(db, NOW)
    assert not db.query(m.DiscoveryJob).count()
    d.tick(db, NOW + timedelta(days=1))
    db.commit()
    job = db.query(m.DiscoveryJob).one()
    assert d.incomplete(db, run.id)
    d.tick(db, NOW + timedelta(days=2))
    assert db.query(m.DiscoveryJob).count() == 1
    seen = []
    def listing(**req):
        seen.append((req['Prefix'], req.get('ContinuationToken')))
        if invalidate:
            source.discovery_generation += 1
            db.commit()
        keys = ['test.BAM','skip.txt']
        more = len(seen) == 1
        return dict(KeyCount=2, IsTruncated=more, NextContinuationToken='next' if more else None,
            Contents=[dict(Key=req['Prefix'] + key, Size=1, StorageClass='STANDARD',
                           ETag='"abc"', LastModified=NOW) for key in keys])
    builds = []
    def clients(*args, **kwargs):
        builds.append(True)
        return SimpleNamespace(list_objects_v2=listing), None, None
    monkeypatch.setattr(w, 'aws_clients', clients)
    for _ in range(3):
        job.attempts += 1
        job.worker_id, job.state, job.lease_expires_at = w.WORKER_ID, 'RUNNING', NOW + timedelta(minutes=5)
        db.commit()
        job._incremental_claim = (job.id, job.attempts, job.worker_id, job.lease_expires_at)
        d.process(db, None, job)
        if invalidate:
            assert job.state == 'FAILED' and db.query(m.ObjectRecord).count() == 12
            return
        assert job.state in ('READY', 'SUCCEEDED'), job.error
        if job.state == 'SUCCEEDED':
            break
    assert len(builds) == (3 if limit == 1 else 1)
    assert job.checkpoint_pages_completed == 3
    from app.diagnostic_evidence import discovery_timings
    timings = discovery_timings(db)['rows']
    assert [row['page'] for row in timings] == [3, 2, 1]
    assert sum(row['client_builds'] for row in timings) == len(builds)
    assert seen == [('a/',None), ('a/','next'), ('b/',None)]
    assert job.objects_new == 2 and source.discovery_generation == 7
    assert job.state == 'SUCCEEDED' and not d.incomplete(db, run.id)
    assert run.status == 'SCHEDULED' and run.completed_at is None
    summary = m.express_import.controls(db, {run.id:run}, True)[run.id]['express_import']
    assert summary['discovery']['history'][0]['objects_new'] == 2
    assert 'cursor' not in str(d.summaries(db))
    run.status, run.completed_at = 'COMPLETED', NOW
    db.commit()
    summary = m.express_import.controls(db, {run.id:run}, True)[run.id]['express_import']
    m.express_import.change(db, source.id, run.id, 'revoke', dict(scope=summary['scope']), 1)
    assert not d.summaries(db)[run.id]['enabled']
    d.tick(db, NOW + timedelta(days=4))
    assert db.query(m.DiscoveryJob).count() == 1


@pytest.mark.parametrize('case', ['normal', 'recovery', 'checkpoint', 'missing_cursor', 'lock_retry',
                                  'lock_defer', 'partial', 'other_error', 'disabled',
                                  'busy', 'revoked', 'changed', 'cancelled'])
def test_cron_to_dedicated_worker(inventory, monkeypatch, case):
    from sqlalchemy.orm import sessionmaker
    from app import discovery_execution, discovery_worker, aws_permission_jobs
    db, source, _ = inventory
    source.status = 'DISCOVERED'
    aws_permission_jobs.install(db.connection())
    db.commit()
    start = m.utcnow()
    monkeypatch.setattr(m, 'utcnow', lambda: start)
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', pipeline_priority=0,
        extensions=['*.bam'], express_scope='SOURCE', approved_destination='target',
        discovery_schedule=dict(cron='0 */12 * * *', authorize_future_restores=True))
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1, role='ADMIN')))
    run_id = m.create_dynamic_waves(source.id, payload, db, admin)['pipeline_run_id']
    now = start + timedelta(days=1)
    monkeypatch.setattr(m, 'utcnow', lambda: now)
    monkeypatch.setattr(w, 'utcnow', lambda: now)
    d.tick(db, now)
    db.commit()
    job = db.query(m.DiscoveryJob).one()
    assert job.mode == 'P0_RECURRING'
    next_at = d.summaries(db)[run_id]['next_at']
    if case not in ('normal', 'lock_retry', 'lock_defer'):
        job.state, job.attempts, job.completed_at = 'FAILED', 1, now
        job.processing_started_at = now
        job.error = 'Source is no longer eligible for remote discovery'
        if case in ('checkpoint', 'missing_cursor'):
            job.error = 'OperationalError (e3q8)'
            job.checkpoint_recorded_at = now
            job.checkpoint_pages_completed, job.checkpoint_objects_observed = 289, 289000
            db.add(m.Event(kind='P0_DISCOVERY_TIMING', source_id=source.id, created_at=now,
                           message=d.json.dumps(dict(job_id=job.id, page=289, attempt=1))))
            if case == 'checkpoint':
                db.execute(d.cycles.update().values(cursor='continue'))
        if case == 'partial':
            job.checkpoint_pages_completed = 1
        if case == 'other_error':
            job.error = 'AccessDenied'
        if case == 'disabled':
            db.execute(d.schedules.update().values(enabled=False))
        if case == 'revoked':
            db.execute(m.express_import.approvals.update().values(revoked_at=now))
        if case == 'changed':
            source.discovery_generation += 1
        if case == 'cancelled':
            job.state = 'CANCELLED'
        if case == 'busy':
            db.add(m.DiscoveryJob(source_id=source.id))
        db.commit()
        d.tick(db, now)
        db.commit()
        if case not in ('recovery', 'checkpoint'):
            assert job.state == ('CANCELLED' if case == 'cancelled' else 'FAILED')
            return
        assert job.state == 'READY' and (job.processing_started_at is None) == (case == 'recovery')
        d.tick(db, now)
        db.commit()
    calls = []
    def listing(**request):
        calls.append(request)
        return dict(KeyCount=2, IsTruncated=False, Contents=[
            dict(Key=key, Size=1, StorageClass='STANDARD', ETag='"abc"', LastModified=now)
            for key in ('new.BAM', 'ignored.txt')])
    monkeypatch.setattr(w, 'aws_clients', lambda *a, **kw: (SimpleNamespace(list_objects_v2=listing), None, None))
    monkeypatch.setattr(w, 'discovery_resource_reason', lambda *_: None)
    monkeypatch.setattr(discovery_execution, 'SessionLocal', sessionmaker(bind=db.bind))
    if case.startswith('lock_'):
        from sqlalchemy.exc import OperationalError
        merge = m.merge_discovery_rows
        failures = [1] * (4 if case == 'lock_defer' else 1)
        def contend(*args):
            merge(*args)
            if failures:
                failures.pop()
                raise OperationalError('checkpoint', {}, SimpleNamespace(sqlstate='55P03'))
        monkeypatch.setattr(m, 'merge_discovery_rows', contend)
        monkeypatch.setattr(d.time, 'sleep', lambda _: None)
    discovery_worker.run_once('raikou-ko')
    db.expire_all()
    if case == 'lock_defer':
        assert job.state == 'READY' and not job.checkpoint_pages_completed and not job.objects_new
        assert not job.error and len(calls) == 1
        return
    assert job.state == 'SUCCEEDED', job.error
    recovered = case in ('recovery', 'checkpoint')
    assert job.attempts == (2 if recovered else 1)
    assert job.objects_new == 1 and job.checkpoint_pages_completed == (290 if case == 'checkpoint' else 1)
    if case == 'checkpoint':
        assert calls[0]['ContinuationToken'] == 'continue'
    assert len(calls) == 1 and calls[0]['Prefix'] == ''
    assert db.query(m.Event).filter_by(kind='P0_DISCOVERY_RECOVERED').count() == int(recovered)
    assert source.status == 'DISCOVERED' and source.discovery_generation == 7
    assert db.query(m.DiscoveryJob).count() == 1 and not d.incomplete(db, run_id)
    assert d.summaries(db)[run_id]['next_at'] == next_at


def test_delayed_claim_preserves_six_hour_floor(inventory, monkeypatch):
    db, source, records = inventory
    monkeypatch.setattr(m, 'utcnow', lambda: NOW)
    payload = m.DynamicWaveCreate(restore_days=3, restore_tier='BULK', pipeline_priority=0,
        express_scope='SOURCE', approved_destination='target',
        discovery_schedule=dict(cron='0 */6 * * *', zone='UTC', authorize_future_restores=True))
    admin = SimpleNamespace(state=SimpleNamespace(console_principal=dict(id=1,role='ADMIN')))
    m.create_dynamic_waves(source.id, payload, db, admin)
    d.tick(db, NOW + timedelta(hours=6))
    job = db.query(m.DiscoveryJob).one()
    job.processing_started_at, job.state = NOW + timedelta(hours=8), 'SUCCEEDED'
    db.commit()
    d.tick(db, NOW + timedelta(hours=12))
    assert db.query(m.DiscoveryJob).count() == 1
    d.tick(db, NOW + timedelta(hours=14))
    assert db.query(m.DiscoveryJob).count() == 2
