"""TTL, automatic checkpoints, freshness, concurrent replacement; no cloud."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pytest
from sqlalchemy import func, select

from app import main, maintenance, console_read_models as producer, host_resources
from app import executive_exports as exports, executive_export_policy as policy
from app import executive_summary_automation as automation
from test_executive_exports import service, queue, state, age_out
from test_executive_summary_csv import point
from test_restored_transfer_priority import session


def test_archived_only_projects_start_preparation_only_for_explicit_work(session):
    from app import executive_automation_store as scheduled
    from app import executive_par
    engine=session.bind
    with engine.begin() as c:
        producer.install(c);exports.install(c);policy.install(c);scheduled.install(c)
        maintenance.locked_control(c)
    session.add(main.MigrationProject(id=7,name='Archived only',archived_at=exports.now()))
    session.commit()
    assert not automation.prepare(engine)
    with exports.transaction(engine) as c:
        encrypted=executive_par.Cipher('test-only').encrypt(
            'https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/TEST/n/test/b/test/o/')
        scheduled.save_par(c,revision=1,encrypted=encrypted,actor=1)
        scheduled.queue_project(c,7,'Archived only')
    assert automation.prepare(engine)
    with engine.connect() as c:
        current=producer.state(c)
        assert current['capture_enabled'] and current['state']=='BUILDING'
    assert not automation.prepare(engine)


def test_lifetime_reuses_exact_bytes_across_owners_without_producer(service, monkeypatch):
    first = queue(service); exports.advance(service)
    with exports.transaction(service, readonly=True) as c:
        body = exports.download(c, first['id'], 7)[1]
        created = exports.utc(c.scalar(select(exports.artifacts.c.created_at)))
    monkeypatch.setattr(exports, 'now', lambda: created+timedelta(hours=2)-timedelta(microseconds=1))
    monkeypatch.setattr(producer, 'published_payload', lambda *_a, **_k: pytest.fail('Cache hit regenerated'))
    monkeypatch.setattr(producer, 'route_enabled', lambda *_a, **_k: pytest.fail('Cache hit consulted producer'))
    monkeypatch.setattr(exports, 'MAX_ACTIVE', 0)  # Ready receipts are not active jobs.
    second = queue(service, owner=8)
    assert second['state'] == 'READY' and state(service, second)['reused']
    with exports.transaction(service, readonly=True) as c:
        assert exports.download(c, second['id'], 8)[1] == body
        assert c.scalar(select(func.count()).select_from(exports.artifacts)) == 1
        assert c.scalar(select(exports.jobs.c.attempts).where(exports.jobs.c.id == second['id'])) == 0
        with pytest.raises(exports.Unavailable, match='NOT_FOUND'):
            exports.download(c, first['id'], 8)


def test_exact_boundary_refreshes_atomically_and_only_keeps_latest_body(service, monkeypatch):
    first = queue(service); exports.advance(service)
    with service.connect() as c:
        created = exports.utc(c.scalar(select(exports.artifacts.c.created_at)))
    monkeypatch.setattr(exports, 'now', lambda: created+timedelta(hours=2))
    newer = point(); newer['read_model']['version'] += 1
    monkeypatch.setattr(producer, 'published_payload', lambda *_a, **_k: newer)
    second = queue(service)
    assert second['state'] == 'QUEUED' and state(service, first)['state'] == 'READY'
    assert exports.advance(service)
    assert state(service, second)['data_version'] == '43'
    assert state(service, first)['state'] == 'EXPIRED'
    with service.connect() as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts)) == 1
        assert c.scalar(select(exports.control.c.artifact_bytes)) == state(service, second)['size_bytes']


def test_policy_change_and_failed_refresh_preserve_last_valid(service, monkeypatch):
    first = queue(service); exports.advance(service)
    at = exports.now()+timedelta(minutes=30)
    monkeypatch.setattr(exports, 'now', lambda: at)
    with exports.transaction(service) as c:
        policy.configure(c, minimum_age_minutes=15, automatic_summaries=True, actor=9)
    assert queue(service)['state'] == 'QUEUED'
    data = point(); data['read_model']['availability'] = 'STALE'
    monkeypatch.setattr(producer, 'published_payload', lambda *_a, **_k: data)
    assert exports.advance(service)
    assert state(service, first)['state'] == 'READY'
    with service.connect() as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts)) == 1
        assert policy.get(c)['updated_by'] == 9


def test_queued_requests_coalesce_after_first_generation(service):
    rows = [queue(service, owner=owner) for owner in range(7, 12)]
    for _ in rows:
        assert exports.advance(service)
    assert all(state(service, row)['state'] == 'READY' for row in rows)
    with service.connect() as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts)) == 1
        assert len(set(c.execute(select(exports.jobs.c.artifact_id)).scalars())) == 1


def test_initial_preparation_survives_old_pilot_retry_limit(service, monkeypatch):
    row = queue(service)
    with service.begin() as c:
        c.execute(exports.jobs.update().where(exports.jobs.c.id == row['id']).values(attempts=360))
    def preparing(*_a, **_kw):
        raise producer.ProjectionUnavailable('Preparing')
    monkeypatch.setattr(producer, 'published_payload', preparing)
    assert exports.advance(service) and state(service, row)['state'] == 'WAITING'


def test_concurrent_intents_reuse_one_project_artifact(service):
    if service.dialect.name == 'postgresql':
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = list(pool.map(lambda owner: queue(service, owner=owner), [7, 8]))
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda _: exports.advance(service), range(2)))
        exports.advance(service)
    else:
        first = queue(service); second = queue(service, owner=8)
        exports.advance(service); exports.advance(service)
    assert state(service, first)['state'] == state(service, second)['state'] == 'READY'
    with service.connect() as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts)) == 1


def test_download_snapshot_survives_concurrent_replacement(service, monkeypatch):
    original = queue(service); exports.advance(service)
    age_out(monkeypatch)
    replacement = queue(service)
    with exports.transaction(service, readonly=True, coherent=True) as c:
        body = exports.download(c, original['id'], 7)[1]
        if service.dialect.name == 'postgresql':
            with ThreadPoolExecutor(max_workers=1) as pool:
                assert pool.submit(exports.advance, service).result(timeout=10)
            assert exports.download(c, original['id'], 7)[1] == body
    if service.dialect.name != 'postgresql':
        assert exports.advance(service)
    assert state(service, replacement)['state'] == 'READY'
    assert state(service, original)['state'] == 'EXPIRED'


def test_real_automatic_checkpoint_resume_incremental_update_and_new_project(session, monkeypatch):
    engine = session.bind
    with engine.begin() as c:
        producer.install(c); exports.install(c); policy.install(c)
        maintenance.locked_control(c)
    assert not automation.prepare(engine)
    project = main.MigrationProject(name='Automatic active project')
    source = main.Source(name='automatic-source', migration_project=project, s3_bucket='test',
        aws_region='sa-east-1', destination_bucket='test', status='DISCOVERED', discovery_completed_at=exports.now())
    session.add(source); session.flush()
    session.add_all([main.ObjectRecord(source_id=source.id, object_key=f'file-{n:05}',
        size_bytes=10**12+n, storage_class='STANDARD', state='DISCOVERED') for n in range(1001)])
    session.commit()
    project_id, source_id = project.id, source.id
    request = queue(engine, project=project_id)
    assert exports.advance(engine) and state(engine, request)['state'] == 'WAITING'
    assert automation.prepare(engine)
    producer.consume_if_enabled(engine, batch_size=7, budget_seconds=.25)
    with engine.connect() as c:
        before = c.execute(select(producer.bootstrap)).all()
    assert not automation.prepare(engine)
    with engine.connect() as c:
        assert c.execute(select(producer.bootstrap)).all() == before
    maintenance.enter(engine, actor='test', reason='checkpoint interruption')
    assert producer.consume_if_enabled(engine, batch_size=7)['state'] == 'PAUSED'
    with engine.begin() as c:
        assert c.execute(select(producer.bootstrap)).all() == before
        # Test-only barrier release in an isolated DB without running tasks.
        c.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(active=False, state='NORMAL'))

    def finish(row):
        for _ in range(250):
            producer.consume_if_enabled(engine, batch_size=200, budget_seconds=2)
            with engine.begin() as c:
                c.execute(exports.jobs.update().where(exports.jobs.c.id == row['id']).values(available_at=exports.now()))
            exports.advance(engine)
            if state(engine, row)['state'] == 'READY':
                # CSV v2 can be ready with explicitly PREPARING source rows.
                # This checkpoint test also asserts complete inventory totals;
                # wait for that separate producer contract, not just the file.
                with engine.connect() as c:
                    try:
                        complete=producer.published_payload(c,'executive',row['project_id'])
                    except producer.ProjectionUnavailable:
                        continue
                    if complete['inventory_available']:
                        return
        pytest.fail(str(state(engine, row)))

    finish(request)
    with engine.connect() as c:
        assert c.execute(select(producer.routes)).first() is None
        snapshot = producer.published_payload(c, 'executive', project_id)
        assert snapshot['total_files'] == 1001
        assert snapshot['total_size_bytes'] == sum(10**12+n for n in range(1001))
    obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source_id,
        main.ObjectRecord.object_key == 'file-00000'))
    obj.state = 'TRANSFERRED'; obj.transferred_at = exports.now(); session.commit()
    age_out(monkeypatch)
    updated = queue(engine, project=project_id)
    assert exports.advance(engine) and state(engine, updated)['state'] == 'WAITING'
    finish(updated)
    with engine.connect() as c:
        refreshed = producer.published_payload(c, 'executive', project_id)
        assert refreshed['total_size_bytes'] == snapshot['total_size_bytes']
        assert refreshed['total_oci_files'] == 1 and refreshed['total_oci_size_bytes'] == 10**12
    assert state(engine, request)['state'] == 'EXPIRED'
    new_project = main.MigrationProject(name='New automatic project')
    new_source = main.Source(name='new-source', migration_project=new_project, s3_bucket='new',
        aws_region='sa-east-1', destination_bucket='new', status='DISCOVERED', discovery_completed_at=exports.now())
    session.add(new_source); session.commit()
    new_request = queue(engine, project=new_project.id)
    finish(new_request)
    with engine.connect() as c:
        assert producer.published_payload(c, 'executive', new_project.id)['total_files'] == 0
    with engine.begin() as c:
        c.execute(producer.control.update().where(producer.control.c.id == 1).values(state='SUSPENDED'))
    assert not automation.prepare(engine)


def test_resource_pressure_has_hysteresis_and_fails_closed(monkeypatch):
    gate = automation.Admission()
    def sample(available):
        return host_resources.Snapshot(10*1024**3, available)
    monkeypatch.setattr(gate.probe, 'sample', lambda: sample(500*1024**2))
    assert not gate.allowed()
    monkeypatch.setattr(gate.probe, 'sample', lambda: sample(1024**3))
    assert not gate.allowed()
    monkeypatch.setattr(gate.probe, 'sample', lambda: sample(3*1024**3))
    assert gate.allowed()
    def unavailable():
        raise host_resources.Unavailable('RESOURCE_TELEMETRY_UNAVAILABLE')
    monkeypatch.setattr(gate.probe, 'sample', unavailable)
    assert not gate.allowed()
