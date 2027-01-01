"""Restore admission and source handoff, without any AWS/OCI operation."""
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
import os
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import BigInteger, create_engine, event, func, insert, select, text
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")

from app import main, real_worker as worker


@compiles(BigInteger, "sqlite")
def _sqlite_id(_type, _compiler, **_kwargs):
    return "INTEGER"


@pytest.fixture(params=["sqlite", "postgres"])
def session(request):
    schema = None
    if request.param == "postgres":
        from sqlalchemy.engine import make_url
        raw = os.getenv("RAIJIN_TEST_POSTGRES_URL")
        if not raw:
            pytest.skip("isolated local PostgreSQL test URL not configured")
        url = make_url(raw)
        assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test"
        schema = "restore_priority_test_" + uuid4().hex[:12]
        admin = create_engine(url)
        with admin.begin() as connection:
            connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    else:
        engine = create_engine("sqlite+pysqlite:///:memory:")
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        worker.maintenance.locked_control(connection)
    try:
        with sessionmaker(bind=engine, expire_on_commit=False)() as current:
            yield current
    finally:
        engine.dispose()
        if schema:
            with admin.begin() as connection:
                connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            admin.dispose()


def queued(session, name, *, source=None, restored=False, expires=False, score=20):
    now = datetime.now(timezone.utc)
    if source is None:
        project = main.MigrationProject(name=name)
        account = main.AwsConnection(label='connection-' + name, secret_ocid='secret-' + name,
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control')
        profile = main.AwsConnectionRegion(aws_connection=account, aws_region='us-east-1',
            control_bucket='control', active=True, s3_addressing_style='auto')
        source = main.Source(name=name, s3_bucket=name, aws_region="us-east-1",
                             aws_bucket_region='us-east-1', aws_connection=account,
                             aws_connection_region=profile, destination_bucket="destination", migration_project=project)
        main.freeze_source_endpoint_configuration(source, account)
        session.add(source)
        session.flush()
    wave = main.Wave(source=source, name=name, max_bytes=1, restore_days=4,
                     restore_tier="BULK", status="TRANSFER_DRAINING")
    session.add(wave)
    session.flush()
    obj = main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=name,
                            size_bytes=1, state=main.ObjectState.RESTORED,
                            storage_class="DEEP_ARCHIVE" if restored else "STANDARD",
                            restore_requested_at=now - timedelta(days=2) if restored else None,
                            restored_at=now)
    session.add(obj)
    session.flush()
    item = main.TransferQueueItem(source_id=source.id, project_id=source.migration_project_id,
                                  wave_id=wave.id, object_id=obj.id, size_bytes=1,
                                  state=main.TransferQueueState.READY, priority_score=score,
                                  restore_expires_at=now + timedelta(days=4) if expires else None)
    session.add(item)
    session.commit()
    return source, wave, obj, item


def test_express_offer_cannot_substitute_an_ordinary_item(session, monkeypatch):
    source, wave, _, item = queued(session, 'offer')
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    session.commit()
    monkeypatch.setattr(worker.express_priority, 'candidate', lambda *a, **kw: None)
    assert not worker.claim_continuous_transfer_batch(session, source, main.runtime_settings(session),
                                                      task, max_items=1, express_item_id=item.id)
    assert item.state == main.TransferQueueState.READY


def test_slot_evidence_is_structured(session):
    from app.diagnostic_evidence import express_slots, admission_timeline
    for message in ('invalid', '{"reason":"secret path"}',
                    '{"reason":"RESERVED","free":[3,"secret"],"slot":3,"key":"secret",'
                    '"version":12,"free_mbps":720.2,"measurement":"OBSERVED","cause":"secret path"}'):
        session.add(main.Event(kind='P0_SLOT_DECISION', message=message))
    session.commit()
    result = express_slots(session)
    row, = result['rows']
    assert row['free'] == [3] and row['reason'] == 'RESERVED' and row['slot'] == 3
    assert row['version'] == 12 and row['measurement'] == 'OBSERVED' and row['free_mbps'] == 720.2
    assert 'secret' not in str(result)
    later = dict(row, id=row['id']+1, reason='RECOVERING')
    timeline = admission_timeline(dict(slot_decisions=dict(rows=[later, row], more=True)))
    assert timeline['rows'] == [row, later] and timeline['truncated']
    assert timeline['metrics']['by_reason'] == {'RESERVED': 1, 'RECOVERING': 1}
    assert timeline['metrics']['publications'] == 1
    assert not admission_timeline({})['available']


def test_housekeeping_waits_for_completions_but_cannot_defer_forever():
    clock = [0.0]
    policy = worker.DeferredLaneHousekeeping(clock=lambda:clock[0])
    clock[0] = 4.9
    assert not policy.due(False)
    clock[0] = 5.0
    assert policy.due(False) and not policy.due(True)
    clock[0] = 9.99
    assert not policy.due(True)
    clock[0] = 10.0
    assert policy.due(True)
    policy.completed()
    assert not policy.due(False)
    clock[0] = 15.0
    assert policy.due(False)


def test_empty_initial_claim_reports_the_attempt_without_fabricating_ready_count(session, monkeypatch):
    reports = []
    real_timing = worker.TransferTiming
    monkeypatch.setattr(worker, 'TransferTiming', lambda source_id, **kwargs:
                        real_timing(source_id, emit=reports.append, enabled=True))
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(start=lambda _initial: None, enabled=True))
    source, anchor, _, _ = queued(session, 'initial-claim-empty')
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); settings = main.runtime_settings(session); session.commit()
    monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', lambda *_args, **_kwargs: [])
    assert not worker.transfer_continuous(session, task, settings)
    assert reports[-1]['no_claim_reasons'] == {'claim_empty': 1}
    assert reports[-1]['ready_samples']['samples'] == 0
    assert reports[-1]['phases']['claim']['count'] == 1


def test_timing_setting_migration_preserves_dispatch_data(session):
    from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
    source, _, _, item = queued(session, 'timing-migration')
    item_id, source_id = item.id, source.id
    settings = main.runtime_settings(session)
    settings.max_throughput_mbps = 777
    session.commit()
    engine = session.get_bind()
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    session.close()
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE runtime_settings DROP COLUMN raiju_transfer_timing_enabled'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 129'))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        row = connection.execute(text('SELECT max_throughput_mbps, raiju_transfer_timing_enabled FROM runtime_settings WHERE id=1')).one()
        assert row[0] == 777 and not row[1]
        assert connection.execute(text('SELECT source_id FROM transfer_queue_items WHERE id=:id'), {'id': item_id}).scalar_one() == source_id


def test_dispatch_counts_are_exact_until_slot_limit_and_bounded_after(session, monkeypatch):
    source, wave, _, first = queued(session, 'bounded-dispatch')
    monkeypatch.setattr(worker, 'RAIJU_MAX_WORKERS', 3)
    now = datetime.now(timezone.utc)
    assert worker._continuous_ready_item_count(session, source.id, now) == 1
    for index in range(5):
        obj = main.ObjectRecord(source_id=source.id, wave_id=wave.id,
            object_key=f'bounded-{index}', size_bytes=1, storage_class='STANDARD',
            state=main.ObjectState.RESTORED)
        session.add(obj)
        session.flush()
        session.add(main.TransferQueueItem(source_id=source.id, wave_id=wave.id,
            object_id=obj.id, size_bytes=1, state=main.TransferQueueState.READY))
    session.commit()
    assert worker._continuous_ready_item_count(session, source.id, now) == 3
    assert worker._continuous_global_ready_item_count(session, now) == 3
    first.state = main.TransferQueueState.LEASED
    wave.status = 'PAUSED'
    session.commit()
    assert worker._continuous_ready_item_count(session, source.id, now) == 0
    assert worker._continuous_global_ready_item_count(session, now) == 0


def test_priority_slack_only_writes_at_bounded_intervals_and_on_boundary(session):
    import json
    source, _, _, item = queued(session, 'slack-write', restored=True, expires=True)
    now = datetime.now(timezone.utc)
    main.refresh_transfer_queue_priorities(session, source.id, now=now)
    session.flush()
    initial = json.loads(item.priority_details_json)['slack_seconds']
    assert main.refresh_transfer_queue_priorities(session, source.id, now=now + timedelta(seconds=5)) == 0
    assert json.loads(item.priority_details_json)['slack_seconds'] == initial
    assert main.refresh_transfer_queue_priorities(session, source.id, now=now + timedelta(seconds=31)) == 1
    assert json.loads(item.priority_details_json)['slack_seconds'] == initial - 31
    # Moving inside the critical threshold must update immediately, even
    # though the informative slack itself changed by less than 30 seconds.
    item.restore_expires_at = now + timedelta(seconds=main.runtime_settings(session).continuous_transfer_min_buffer_seconds + 75)
    main.refresh_transfer_queue_priorities(session, source.id, now=now)
    prior = item.priority_score
    main.refresh_transfer_queue_priorities(session, source.id, now=now + timedelta(seconds=20))
    assert item.priority_score != prior


def test_wave_availability_cache_reuses_aggregate_but_rechecks_expiry(session):
    source, wave, _, item = queued(session, 'cached-priority', restored=True, expires=True)
    now = datetime.now(timezone.utc)
    cache = main.WaveAvailabilityCache(ttl_seconds=60)
    statements = []
    def capture(_conn, _cursor, statement, _parameters, _context, _many):
        if 'group by objects.wave_id' in statement.lower():
            statements.append(statement)
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        main.refresh_transfer_queue_priorities(session, source.id, now=now, availability_cache=cache)
        session.flush()
        main.refresh_transfer_queue_priorities(session, source.id, now=now, availability_cache=cache)
        assert len(statements) == 1
        item.restore_expires_at = now - timedelta(seconds=1)
        session.flush()
        main.refresh_transfer_queue_priorities(session, source.id, now=now, availability_cache=cache)
        assert item.state == main.TransferQueueState.REAPPROVAL_REQUIRED
        cache.ttl_seconds = 0
        session.rollback()
        main.refresh_transfer_queue_priorities(session, source.id, now=now, availability_cache=cache)
        assert len(statements) == 2
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)


def test_claim_never_reserves_expired_restore_with_warm_cache(session):
    source, expired_wave, _, expired = queued(session, 'expired-cache', restored=True, expires=True)
    _, live_wave, _, live = queued(session, 'live-cache', source=source, restored=True, expires=True)
    task = main.Task(wave_id=live_wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    cache = main.WaveAvailabilityCache(ttl_seconds=60)
    main.refresh_transfer_queue_priorities(session, source.id, availability_cache=cache)
    session.flush()
    expired.restore_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    session.flush()
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task,
                                                     max_items=1, availability_cache=cache)
    assert [item.id for item in claimed] == [live.id]
    assert expired.state == main.TransferQueueState.REAPPROVAL_REQUIRED
    assert expired_wave.restore_reapproval_required


def test_restore_expiring_during_claim_is_not_leased(session, monkeypatch):
    source, wave, _, item = queued(session, 'expires-during-claim', restored=True, expires=True)
    start = datetime.now(timezone.utc)
    item.restore_expires_at = start + timedelta(seconds=1)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    times = iter([start, start + timedelta(seconds=2)])
    monkeypatch.setattr(worker, '_continuous_source_now', lambda _source: next(times))
    assert worker.claim_continuous_transfer_batch(session, source, settings, task,
        max_items=1, availability_cache=main.WaveAvailabilityCache()) == []
    assert item.state == main.TransferQueueState.REAPPROVAL_REQUIRED
    assert item.lease_token is None


def test_reapproval_wave_does_not_hide_another_eligible_wave(session):
    source, held_wave, _, held = queued(session, 'held-wave', restored=True, expires=True)
    _, live_wave, _, live = queued(session, 'other-live-wave', source=source, restored=True, expires=True)
    held_wave.status = 'RESTORE_REAPPROVAL_REQUIRED'
    held.restore_expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    task = main.Task(wave_id=live_wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    assert worker._continuous_ready_item_count(session, source.id, datetime.now(timezone.utc)) == 1
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task,
        max_items=1, availability_cache=main.WaveAvailabilityCache())
    assert [item.id for item in claimed] == [live.id]
    assert held.state == main.TransferQueueState.READY


def test_reapproval_wave_does_not_trigger_competing_source_yield(session):
    current, _, _, current_item = queued(session, 'current-live', restored=True, expires=True)
    other, held_wave, _, _ = queued(session, 'other-held', restored=True, expires=True)
    held_wave.status = 'RESTORE_REAPPROVAL_REQUIRED'
    session.add(main.Task(wave_id=held_wave.id, kind='TRANSFER_CONTINUOUS',
                          state=main.TaskState.READY, available_at=datetime.now(timezone.utc)))
    session.commit()
    assert not worker.global_lane_has_competing_ready_item(session, current.id)
    assert main.select_global_transfer_lane_candidate(session, {current.id, other.id}).id == current_item.id


def test_claim_candidate_skips_concurrent_row_lock(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locking')
    source, _, _, first = queued(session, 'locked-candidate', restored=True, expires=True)
    _, _, _, second = queued(session, 'unlocked-candidate', source=source, restored=True, expires=True)
    first.restore_expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    second.restore_expires_at = datetime.now(timezone.utc) + timedelta(hours=2)
    session.commit()
    session.scalar(select(main.TransferQueueItem.id).where(main.TransferQueueItem.id == first.id).with_for_update())
    other_factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    with other_factory() as other:
        other.execute(text("SET LOCAL lock_timeout = '2s'"))
        result = other.scalar(worker._continuous_item_query(source.id, datetime.now(timezone.utc))
                              .with_for_update(skip_locked=True).limit(1))
        assert result.id == second.id


@pytest.mark.parametrize('restored', [False, True])
def test_concurrent_dispatchers_never_claim_same_item(session, restored):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('row-lock concurrency requires PostgreSQL')
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    source, wave, _, _ = queued(session, 'concurrent-claim', restored=restored, expires=restored)
    for index in range(7):
        queued(session, f'concurrent-{index}', source=source, restored=restored, expires=restored)
    if restored:
        for item in session.scalars(select(main.TransferQueueItem).where(main.TransferQueueItem.source_id == source.id)):
            item.restore_expires_at = datetime.now(timezone.utc) + timedelta(hours=5)
            item.predicted_transfer_seconds = 6 * 3600
    main.runtime_settings(session)
    tasks = [main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
             for _ in range(2)]
    session.add_all(tasks); session.commit()
    task_ids, source_id = [task.id for task in tasks], source.id
    barrier = Barrier(2, timeout=10)
    factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    def claim(task_id):
        with factory() as local:
            local.execute(text("SET LOCAL lock_timeout = '5s'"))
            local.execute(text("SET LOCAL statement_timeout = '15s'"))
            local_source = local.get(main.Source, source_id)
            local_task = local.get(main.Task, task_id)
            settings = main.runtime_settings(local)
            barrier.wait()
            items = worker.claim_continuous_transfer_batch(local, local_source, settings, local_task, max_items=4)
            ids = [item.id for item in items]
            local.commit()
            return ids
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(claim, task_ids))
    assert all(results)
    assert not set(results[0]).intersection(results[1])
    assert sum(map(len, results)) <= 8


def test_claim_loads_objects_once_for_bounded_batch(session):
    source, wave, _, _ = queued(session, 'batch-load')
    for index in range(3):
        queued(session, f'batch-load-{index}', source=source)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    statements = []
    def capture(_conn, _cursor, statement, _params, _context, _many):
        normalized = ' '.join(statement.lower().split())
        if 'from objects' in normalized and 'where objects.id in (' in normalized:
            statements.append(normalized)
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=4)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert len(claimed) == 4 and len(statements) == 1
    assert all(item.state == main.TransferQueueState.LEASED and item.lease_token for item in claimed)
    assert all(session.get(main.ObjectRecord, item.object_id).state == main.ObjectState.TRANSFERRING
               for item in claimed)


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_DISPATCH_SCALE') != '1', reason='synthetic scale opt-in')
def test_priority_cache_on_large_synthetic_wave(session):
    source, wave, _, _ = queued(session, 'synthetic-priority', restored=True, expires=True)
    object_count = int(os.getenv('RAIJIN_TEST_DISPATCH_OBJECTS', '30000'))
    session.execute(insert(main.ObjectRecord), [dict(source_id=source.id, wave_id=wave.id,
        object_key=f'synthetic-{index}', size_bytes=1, storage_class='STANDARD',
        state=main.ObjectState.RESTORED) for index in range(object_count)])
    session.commit()
    cache = main.WaveAvailabilityCache(ttl_seconds=60)
    start = time.perf_counter()
    main.refresh_transfer_queue_priorities(session, source.id, availability_cache=cache)
    cold = time.perf_counter() - start
    session.flush()
    start = time.perf_counter()
    main.refresh_transfer_queue_priorities(session, source.id, availability_cache=cache)
    warm = time.perf_counter() - start
    print(f'synthetic {object_count + 1} objects {session.bind.dialect.name}: cold={cold:.3f}s warm={warm:.3f}s')
    assert cache.get(wave.id, time.monotonic()) == (object_count + 1, object_count + 1)


@pytest.mark.parametrize("expires", [True, False])
def test_restored_work_beats_ordinary_even_with_stale_lower_score(session, expires):
    ordinary, _, _, _ = queued(session, "ordinary", score=100)
    restored, _, _, item = queued(session, "restored", restored=True, expires=expires, score=1)
    selected = main.select_global_transfer_lane_candidate(session, {ordinary.id, restored.id})
    assert selected.id == item.id
    decision = session.scalar(select(main.TransferLaneDecision))
    expected = ("Source selected by restore deadline risk or unknown duration" if expires
                else "Restored work selected by deadline risk and source rotation")
    assert decision.queue_item_id == item.id
    assert decision.reason.startswith(expected)


def test_earliest_expiry_precedes_a_later_copy_with_a_higher_stale_score(session):
    first, _, _, lead = queued(session, "earliest", restored=True, expires=True, score=1)
    second, _, _, later = queued(session, "later", restored=True, expires=True, score=100)
    later.restore_expires_at += timedelta(days=1)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {first.id, second.id}).id == lead.id


@pytest.mark.parametrize("block", ["source-drain", "project-drain", "project-pause", "wave-pause", "retry", "leased", "archived"])
def test_ineligible_restored_work_neither_wins_nor_forces_a_handoff(session, block):
    source, _, _, ordinary = queued(session, "ordinary")
    restored, wave, _, item = queued(session, "restored", restored=True, expires=True)
    if block == "source-drain":
        restored.continuous_transfer_drain_requested = True
    elif block == "project-drain":
        restored.migration_project.continuous_transfer_drain_requested = True
    elif block == "project-pause":
        restored.migration_project.status = "PAUSED"
    elif block == "wave-pause":
        wave.status = "PAUSED"
    elif block == "retry":
        item.state = main.TransferQueueState.RETRY_WAIT
        item.retry_at = datetime.now(timezone.utc) + timedelta(hours=1)
    elif block == "leased":
        item.state = main.TransferQueueState.LEASED
    else:
        restored.archived_at = datetime.now(timezone.utc)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id, restored.id}).id == ordinary.id
    assert not worker.global_lane_has_competing_ready_item(session, source.id)


@pytest.mark.parametrize("state", ["READY", "RETRY_WAIT", "MULTIPART_RESUME"])
def test_source_local_claim_also_prefers_restores_without_expiry(session, state):
    source, anchor, _, _ = queued(session, "same-source", score=100)
    _, _, _, restored = queued(session, "same-source-restore", source=source, restored=True, score=1)
    restored.state = state
    restored.retry_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    task = main.Task(wave_id=anchor.id, kind="TRANSFER_CONTINUOUS", state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    batch = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
    assert [item.id for item in batch] == [restored.id]
    assert batch[0].state == main.TransferQueueState.LEASED


@pytest.mark.parametrize('fault', ['none', 'region', 'expired'])
def test_refill_starts_bounded_cohort_when_copies_finish_immediately(session, monkeypatch, fault):
    source, anchor, _, _ = queued(session, 'fast-refill')
    for index in range(7):
        _, _, obj, _ = queued(session, f'fast-refill-{index}', source=source)
        if fault == 'region':
            obj.multipart_upload_id = f'existing-upload-{index}'
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    claim_sizes, submissions, calls_at_wait, route_invalid, expired_items = [], [], [], [False], []
    real_claim = worker.claim_continuous_transfer_batch
    real_route_check = worker.persisted_source_region_ready
    monkeypatch.setattr(worker, 'persisted_source_region_ready',
                        lambda *args: not route_invalid[0] and real_route_check(*args))
    def claim(*args, **kwargs):
        if not claim_sizes:
            kwargs['max_items'] = 1
        claim_sizes.append(kwargs.get('max_items'))
        batch = real_claim(*args, **kwargs)
        if fault == 'expired' and len(claim_sizes) == 2 and batch:
            batch[0].restore_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
            expired_items.append(batch[0].id)
        return batch
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            obj = session.get(main.ObjectRecord, object_id)
            obj.state = main.ObjectState.TRANSFERRED
            obj.transferred_at = datetime.now(timezone.utc)
            session.flush()
            future = Future(); future.set_result(None); submissions.append(object_id)
            if fault == 'region' and len(submissions) == 2:
                route_invalid[0] = True
            return future
    def wait_for_copy(futures, **_kwargs):
        calls_at_wait.append(len(submissions))
        return set(futures), set()
    allocation = {'target': 4, 'effective_worker_cap': 4, 'observed_lane_mbps': 0,
                  'observed_per_raiju_mbps': 0, 'host_capacity_factor': 1,
                  'host_capacity_reason': 'test', 'marginal_gain_mbps': 0, 'reason': 'test'}
    monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', claim)
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', wait_for_copy)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=4, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (4, None))
    worker.transfer_continuous(session, task, settings)
    assert claim_sizes[:2] == [1, 4]
    if fault == 'region':
        assert len(submissions) == 2
        assert task.state == main.TaskState.READY
        assert not session.scalar(select(func.count(main.TransferQueueItem.id)).where(
            main.TransferQueueItem.state == main.TransferQueueState.LEASED))
        assert session.scalar(select(func.count(main.TransferQueueItem.id)).where(
            main.TransferQueueItem.state == main.TransferQueueState.MULTIPART_RESUME)) >= 1
    elif fault == 'expired':
        assert len(submissions) == 1
        assert session.get(main.TransferQueueItem, expired_items[0]).state == main.TransferQueueState.REAPPROVAL_REQUIRED
        assert not session.scalar(select(func.count(main.TransferQueueItem.id)).where(
            main.TransferQueueItem.state == main.TransferQueueState.LEASED))
    else:
        assert calls_at_wait[:2] == [1, 5]
        assert len(submissions) == 8
        assert task.state == main.TaskState.SUCCEEDED


@pytest.mark.parametrize('express_waiting', [False, True])
def test_refill_settles_finished_copy_before_claiming_another_slot(session, monkeypatch, express_waiting):
    reports = []
    timing_class = worker.TransferTiming
    monkeypatch.setattr(worker, 'TransferTiming', lambda source_id, **kwargs: timing_class(source_id, emit=reports.append, enabled=True))
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(start=lambda _initial: None, enabled=True))
    source, anchor, _, first_item = queued(session, 'prompt-settlement')
    for index in range(3):
        _, _, record, queued_item = queued(session, f'prompt-settlement-{index}', source=source)
        record.size_bytes = queued_item.size_bytes = 100
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 1
    settings.continuous_transfer_batch_max_bytes = 1
    session.commit()
    pending, claims, wait_calls, observed_completed = {}, [], [], []
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            future = Future(); pending[future] = object_id
            return future
    def complete(future):
        obj = session.get(main.ObjectRecord, pending[future])
        obj.state = main.ObjectState.TRANSFERRED
        obj.delivery_integrity_status = 'OCI_ACCEPTED'
        obj.transferred_at = datetime.now(timezone.utc)
        session.flush()
        # The first completion exercises synchronous reconciliation without
        # a receipt. Only later, measured deliveries may contribute bytes.
        future.set_result(None if obj.id == first_item.object_id else
                          worker.Delivery(obj.id, obj.size_bytes, obj.transferred_at, reused_bytes=90))
    real_claim = worker.claim_continuous_transfer_batch
    def claim(*args, **kwargs):
        claims.append(1)
        if len(claims) == 2:
            complete(next(iter(pending)))
            if express_waiting:
                from app import express_import as p, express_import_authority as auth
                p.active.create(session.connection(), checkfirst=True)
                session.execute(insert(p.active).values(slot=1, run_id=76, wave_id=anchor.id))
                monkeypatch.setattr(worker.express_priority, 'ui_build', lambda: True)
                monkeypatch.setattr(auth, 'candidate', lambda *a, **kw: None)
        if len(claims) == 3:
            session.expire_all()
            assert session.get(main.TransferQueueItem, first_item.id).state == main.TransferQueueState.TRANSFERRED
            assert not any(observed_completed)
        return real_claim(*args, **kwargs)
    def wait_for_copy(futures, **_kwargs):
        wait_calls.append(1)
        if len(wait_calls) == 1:
            return set(), set(futures)
        if len(wait_calls) == 2:
            # The completed slot must re-enter global election before reuse.
            assert len(futures) == (2 if express_waiting else 3)
        done = {future for future in futures if future.done()}
        if not done:
            future = next(iter(futures)); complete(future); done = {future}
        for future in done: pending.pop(future, None)
        return done, set(futures) - done
    allocation = {'target':3, 'effective_worker_cap':3, 'observed_lane_mbps':0,
                  'observed_per_raiju_mbps':0, 'host_capacity_factor':1,
                  'host_capacity_reason':'test', 'marginal_gain_mbps':0, 'reason':'test'}
    monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', claim)
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', wait_for_copy)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    def sample(*_args, **kwargs):
        observed_completed.append(kwargs['completed_bytes'])
        return 0, False
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', sample)
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=3, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (3, None))
    worker.transfer_continuous(session, task, settings)
    assert len(claims) >= 3
    assert task.state == main.TaskState.SUCCEEDED
    assert any(value > 0 for value in observed_completed)
    assert set(observed_completed) <= {0, 10, 20, 30}
    assert reports and reports[-1]['source_id'] == source.id
    assert reports[-1]['phases']['settle']['count'] >= 1
    assert reports[-1]['phases']['claim']['count'] >= 1
    assert reports[-1]['worker_calls']['returned'] >= 1


@pytest.mark.parametrize("fail_commit", [False, True])
def test_finished_copies_do_not_require_housekeeping_before_refill(session, monkeypatch, fail_commit):
    """Three quick completions still refresh candidate priority in each real claim."""
    reports = []
    real_timing = worker.TransferTiming
    monkeypatch.setattr(worker, 'TransferTiming', lambda source_id, **kwargs:
                        real_timing(source_id, emit=reports.append, enabled=True))
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(start=lambda _initial: None, enabled=True))
    # Keep the housekeeping interval deterministic without changing the global
    # time module used by SQLAlchemy, the rate controller or the tracer.
    class WorkerClock:
        def monotonic(self): return 0
        def __getattr__(self, name): return getattr(time, name)
    monkeypatch.setattr(worker, 'time', WorkerClock())
    source, anchor, _, _ = queued(session, 'bounded-housekeeping')
    for index in range(3):
        queued(session, f'bounded-housekeeping-{index}', source=source)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 1
    settings.continuous_transfer_batch_max_bytes = 1
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); session.commit()
    priority_calls = []
    original = worker.refresh_transfer_queue_priorities
    def priority(*args, **kwargs):
        priority_calls.append(True)
        time.sleep(0.03)  # Synthetic database cost, identical on both revisions.
        return original(*args, **kwargs)
    original_reconcile = worker.reconcile_continuous_source_waves
    def reconcile(*args, **kwargs):
        time.sleep(0.03)
        return original_reconcile(*args, **kwargs)
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            obj = session.get(main.ObjectRecord, object_id)
            obj.state = main.ObjectState.TRANSFERRED
            obj.transferred_at = datetime.now(timezone.utc)
            session.flush()
            result = Future(); result.set_result(None); return result
    monkeypatch.setattr(worker, 'refresh_transfer_queue_priorities', priority)
    monkeypatch.setattr(worker, 'reconcile_continuous_source_waves', reconcile)
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', lambda futures, **_kwargs: (set(futures), set()))
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    allocation = {'target':2, 'effective_worker_cap':2, 'observed_lane_mbps':0,
                  'observed_per_raiju_mbps':0, 'host_capacity_factor':1,
                  'host_capacity_reason':'test', 'marginal_gain_mbps':0, 'reason':'test'}
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=2, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (2, None))
    if fail_commit:
        def reject_settlement(current):
            if any(isinstance(row, main.TransferLaneSegment) and row.completed_at
                   for row in current.identity_map.values()):
                raise RuntimeError("synthetic settlement commit failure")
        event.listen(session, "before_commit", reject_settlement)
        try:
            with pytest.raises(RuntimeError, match="synthetic settlement commit failure"):
                worker.transfer_continuous(session, task, settings)
        finally:
            event.remove(session, "before_commit", reject_settlement)
            session.rollback()
        assert reports[-1]["dispatch_session"]["samples"] == 0
        assert not session.scalar(select(func.count(main.TransferLaneSegment.id)).where(
            main.TransferLaneSegment.completed_at.is_not(None)))
        return
    started = time.perf_counter()
    worker.transfer_continuous(session, task, settings)
    elapsed = time.perf_counter() - started
    samples = reports[-1]['occupancy_samples']
    print(f'SYNTHETIC_REFILL objects=4 elapsed_s={elapsed:.3f} objects_per_s={4/elapsed:.2f} '
          f'active_sum={samples["active_sum"]} target_sum={samples["target_sum"]} '
          f'samples={samples["samples"]}')
    assert task.state == main.TaskState.SUCCEEDED
    assert len(priority_calls) == 3  # initial, final reconciliation, next-task check
    assert reports[-1]['worker_calls']['returned'] == 4
    retained = reports[-1]['dispatch_session']
    assert retained['samples'] >= 4
    assert retained['segments_max'] == 0  # one immediate copy per claim
    assert retained['identity_map_max'] > 0
    assert session.scalar(select(func.count(main.TransferLaneSegment.id)).where(
        main.TransferLaneSegment.source_id == source.id,
        main.TransferLaneSegment.completed_at.is_not(None),
        main.TransferLaneSegment.exit_reason == 'OCI delivery accepted with cryptographic evidence',
    )) == 4
    assert 'priority_refresh' not in reports[-1]['phases']
    assert 'bandwidth_refresh' not in reports[-1]['phases']
    assert 'wave_reconcile' not in reports[-1]['phases']


def test_warm_dispatch_rechecks_new_restore_and_excludes_expired(session):
    source, wave, _, ordinary = queued(session, 'normal-warm')
    _, _, _, expired = queued(session, 'expired-warm', source=source, restored=True, expires=True)
    _, _, _, urgent = queued(session, 'urgent-warm', source=source, restored=True, expires=True)
    expired.restore_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    urgent.restore_expires_at = datetime.now(timezone.utc) + timedelta(minutes=2)
    urgent.priority_score = 1
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    window = worker.DispatchPriorityWindow()
    window.page_at = time.monotonic()
    assert not window.due(window.page_at + 4.99)
    assert window.due(window.page_at + 5)
    batch = worker.claim_continuous_transfer_batch(session, source, settings, task,
        max_items=1, availability_cache=window)
    assert [item.id for item in batch] == [urgent.id]
    assert urgent.priority_score > 1
    assert not expired.lease_token and not ordinary.lease_token


def test_expiry_skips_committing_delivery_and_recovers_interrupted_peer(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locking')
    source, _, copying, closing = queued(session, 'closing')
    _, _, stopped, retry = queued(session, 'interrupted', source=source)
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    for item, obj in ((closing, copying), (retry, stopped)):
        item.state, item.lease_token = 'LEASED', 'owned'
        item.lease_expires_at = now - timedelta(seconds=1)
        obj.state = 'TRANSFERRING'
    stopped.multipart_upload_id = 'keep'
    session.commit()
    with sessionmaker(bind=session.bind).begin() as writer:
        receipt = writer.get(main.ObjectRecord, copying.id)
        receipt.state, receipt.transferred_at = 'TRANSFERRED', now
        writer.flush()
        session.execute(text("SET LOCAL lock_timeout = '2s'"))
        assert worker.recover_expired_continuous_item_leases(session, source) == 1
        session.commit()
        assert closing.state == 'LEASED' and closing.lease_token == 'owned'
        assert retry.state == 'MULTIPART_RESUME' and not retry.lease_token
        assert stopped.state == 'RESTORED' and stopped.multipart_upload_id == 'keep'
    # The controller's identity map still predates the worker's receipt.
    assert copying.state == 'TRANSFERRING'
    assert worker.recover_expired_continuous_item_leases(session, source) == 0
    now += timedelta(seconds=worker.CONTINUOUS_SETTLEMENT_GRACE_SECONDS + 1)
    assert worker.recover_expired_continuous_item_leases(session, source) == 1
    assert closing.state == 'TRANSFERRED' and not closing.lease_token
    assert closing.transferred_at == now - timedelta(seconds=worker.CONTINUOUS_SETTLEMENT_GRACE_SECONDS + 1)
    session.commit()
    session.refresh(copying)
    assert copying.state == 'TRANSFERRED' and copying.transferred_at == closing.transferred_at


def test_warm_claim_skips_only_history_and_recovers_expired_lease(session, monkeypatch):
    source, wave, obj, item = queued(session, 'warm-recovery')
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    window = worker.DispatchPriorityWindow()
    calls = []
    repair = worker.reconcile_continuous_lane_history
    def observed(*args):
        calls.append(True)
        return repair(*args)
    monkeypatch.setattr(worker, 'reconcile_continuous_lane_history', observed)
    def claim():
        return worker.claim_continuous_transfer_batch(session, source, settings, task,
            max_items=1, availability_cache=window)
    assert claim() == [item]
    session.commit()
    token = item.lease_token
    assert claim() == []
    assert len(calls) == 1
    item.lease_expires_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    session.commit()
    assert claim() == [item]
    assert len(calls) == 2 and item.lease_token != token
    obj.state = main.ObjectState.TRANSFERRED
    obj.transferred_at = datetime.now(timezone.utc) - timedelta(hours=1)
    session.commit()
    assert claim() == []
    assert len(calls) == 3 and item.state == main.TransferQueueState.TRANSFERRED
    assert item.lease_token is None


def test_single_slot_claim_limits_locked_candidate_page(session):
    source, wave, _, _ = queued(session, 'single-candidate')
    for index in range(4):
        queued(session, f'single-candidate-{index}', source=source)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING)
    session.add(task); session.commit()
    seen = []
    def capture(_connection, _cursor, sql, _parameters, context, _many):
        normalized = ' '.join(sql.lower().split())
        if ('from transfer_queue_items' in normalized and 'order by' in normalized
                and 'limit' in normalized and 'transfer_queue_items.priority_score' in normalized):
            seen.append((normalized, context.compiled_parameters[0]))
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        items = worker.claim_continuous_transfer_batch(session, source, main.runtime_settings(session), task, max_items=1)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert len(items) == 1 and seen
    sql, parameters = seen[-1]
    assert parameters.get('param_1') == 1
    if session.bind.dialect.name == 'postgresql':
        # The ordinary retry/fresh selector locks only the queue row.
        assert 'for update of transfer_queue_items skip locked' in sql


def test_fast_copy_during_initial_fill_returns_unstarted_leases(session, monkeypatch):
    source, anchor, _, first = queued(session, 'fast-initial')
    for index in range(2): queued(session, f'fast-initial-{index}', source=source)
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 3
    settings.continuous_transfer_batch_max_bytes = 3
    session.commit()
    claims, submitted = [], []
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            submitted.append(object_id)
            obj = session.get(main.ObjectRecord, object_id)
            obj.state = main.ObjectState.TRANSFERRED
            obj.transferred_at = datetime.now(timezone.utc)
            session.flush()
            future = Future(); future.set_result(None)
            return future
    original_claim = worker.claim_continuous_transfer_batch
    def claim(*args, **kwargs):
        claims.append(1)
        if len(claims) == 2:
            session.expire_all()
            assert session.get(main.TransferQueueItem, first.id).state == main.TransferQueueState.TRANSFERRED
            assert session.scalar(select(func.count(main.TransferQueueItem.id)).where(
                main.TransferQueueItem.source_id == source.id, main.TransferQueueItem.state == main.TransferQueueState.LEASED)) == 0
            remaining = list(session.scalars(select(main.TransferQueueItem).where(
                main.TransferQueueItem.source_id == source.id, main.TransferQueueItem.state == main.TransferQueueState.READY)))
            assert len(remaining) == 2 and all(item.attempts == 0 for item in remaining)
        return original_claim(*args, **kwargs)
    allocation = {'target':3, 'effective_worker_cap':3, 'observed_lane_mbps':0,
                  'observed_per_raiju_mbps':0, 'host_capacity_factor':1,
                  'host_capacity_reason':'test', 'marginal_gain_mbps':0, 'reason':'test'}
    monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', claim)
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=3, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (3, None))
    worker.transfer_continuous(session, task, settings)
    assert len(submitted) == 3
    assert task.state == main.TaskState.SUCCEEDED


def test_restart_counts_only_new_payload_in_lane_history_and_forecast(session, monkeypatch):
    from app import restore_slack

    now = datetime.now(timezone.utc)
    monkeypatch.setattr(main, "utcnow", lambda: now)
    start = now - timedelta(seconds=20)
    state = main.RuntimeLaneControlState(id=1, sample_at=start, sample_progress_json="{}")
    session.add(state)
    session.flush()
    size = 56_383_550_000
    delta = worker._completed_bytes_in_sample(
        state, 1, size, start + timedelta(seconds=1), reused_bytes=55_000_000_000)
    assert delta == 1_383_550_000
    assert worker._completed_bytes_in_sample(state, 2, size, start, reused_bytes=size) == 0
    assert worker._continuous_aggregate_rate_sample(
        session, state, [], now=now, completed_bytes=delta) == (553.42, True)
    session.flush()
    assert state.observed_lane_mbps == 553.42
    assert main.current_lane_rate(session, now)["transfer_live_mbps"] == 553.42
    assert [p["mbps"] for p in main.transfer_throughput_history(session)["points"]] == [553.42]
    assert [p.aggregate_mbps for p in restore_slack.recent_samples(session.connection())] == [553.42]
    assert worker._continuous_operational_ceiling_mbps(session, 1000, now=now)[1] == 1


def test_async_delivery_is_not_also_active_progress(session):
    _, _, obj, item = queued(session, "late-finalizer")
    now = datetime.now(timezone.utc)
    obj.size_bytes = item.size_bytes = 100_000_000
    item.state = main.TransferQueueState.LEASED
    obj.state = main.ObjectState.TRANSFERRED
    obj.transfer_started_at = now - timedelta(seconds=30)
    obj.transfer_progress_at = obj.transferred_at = now
    obj.transfer_progress_bytes = obj.size_bytes
    state = main.RuntimeLaneControlState(id=1, sample_at=now - timedelta(seconds=20),
                                         sample_progress_json='{"%s":50000000}' % obj.id)
    session.add(state)
    session.flush()
    delta = worker._completed_bytes_in_sample(
        state, obj.id, obj.size_bytes, obj.transfer_started_at, reused_bytes=30_000_000)
    assert delta == 50_000_000
    assert worker._continuous_aggregate_rate_sample(
        session, state, [item.id], now=now, completed_bytes=delta) == (20.0, True)
    assert state.sample_progress_json == "{}"
    assert worker._continuous_aggregate_rate_sample(
        session, state, [item.id], now=now + timedelta(seconds=20)) == (20.0, False)
    session.flush()
    assert session.scalar(select(main.RuntimeLaneMeasurement.active_workers)) == 0


def test_restarted_object_requires_reconciled_progress_in_same_attempt(session):
    _, _, obj, item = queued(session, "restart-progress")
    now = datetime.now(timezone.utc)
    obj.size_bytes = item.size_bytes = 100_000_000
    item.state = main.TransferQueueState.LEASED
    obj.state = main.ObjectState.TRANSFERRING
    obj.transfer_progress_bytes = 30_000_000
    obj.transfer_started_at = obj.transfer_progress_at = now - timedelta(seconds=5)
    state = main.RuntimeLaneControlState(id=1, sample_at=now - timedelta(seconds=20),
                                         sample_progress_json='{"%s":10000000}' % obj.id)
    session.add(state)
    session.flush()
    assert worker._continuous_aggregate_rate_sample(session, state, [item.id], now=now) == (0, False)
    obj.transfer_progress_at = now + timedelta(seconds=1)
    obj.transfer_progress_bytes = 90_000_000
    session.flush()
    assert worker._continuous_aggregate_rate_sample(
        session, state, [item.id], now=now + timedelta(seconds=1)) == (0, False)
    assert state.observed_at is None
    obj.transfer_progress_at = now + timedelta(seconds=21)
    obj.transfer_progress_bytes = 95_000_000
    session.flush()
    assert worker._continuous_aggregate_rate_sample(
        session, state, [item.id], now=now + timedelta(seconds=21)) == (2.0, True)


def test_unknown_or_expired_lane_baseline_cannot_publish_new_capacity(session):
    now = datetime.now(timezone.utc)
    previous_at = now - timedelta(minutes=10)
    for raw, age in [("[]", 20), ("bad", 20), ('{"1":-1}', 20), ("{}", 61), ("{}", -1)]:
        state = main.RuntimeLaneControlState(sample_at=now - timedelta(seconds=age),
            sample_progress_json=raw, observed_lane_mbps=500, observed_at=previous_at)
        assert worker._continuous_aggregate_rate_sample(
            session, state, [], now=now, completed_bytes=50_000_000_000) == (500, False)
        assert state.observed_at == previous_at and state.sample_at == now
        assert worker._completed_bytes_in_sample(
            state, 2, 50_000_000_000, now - timedelta(seconds=1)) == 0
    assert session.scalar(select(func.count(main.RuntimeLaneMeasurement.id))) == 0


def test_completed_small_copy_rate_is_recorded_when_no_objects_remain_active(session):
    now = datetime.now(timezone.utc)
    state = main.RuntimeLaneControlState(id=1, sample_at=now-timedelta(seconds=20),
                                         sample_progress_json='{}')
    session.add(state); session.flush()
    rate, fresh = worker._continuous_aggregate_rate_sample(
        session, state, [], now=now, completed_bytes=10_000_000)
    assert fresh and rate == 4.0
    assert session.scalar(select(func.count(main.RuntimeLaneMeasurement.id))) == 1
    assert worker._continuous_aggregate_rate_sample(
        session, state, [], now=now+timedelta(seconds=20)) == (4.0, False)


def test_empty_restore_probe_does_not_scan_a_large_ordinary_inventory(session):
    if session.bind.dialect.name != "postgresql":
        pytest.skip("PostgreSQL execution-plan check")
    source, wave, _, _ = queued(session, "large-ordinary")
    session.execute(main.ObjectRecord.__table__.insert(), [
        {"source_id": source.id, "wave_id": wave.id, "object_key": f"ordinary-{index}",
         "size_bytes": 1, "state": main.ObjectState.RESTORED, "storage_class": "STANDARD"}
        for index in range(10_000)
    ])
    session.execute(text("ANALYZE objects"))
    query = worker._continuous_item_query(source.id, datetime.now(timezone.utc)).where(
        main.TransferQueueItem.object_id.in_(main.restored_transfer_item_ids(source.id))
    ).with_only_columns(main.TransferQueueItem.id).order_by(None).limit(1)
    sql = str(query.compile(dialect=session.bind.dialect, compile_kwargs={"literal_binds": True}))
    plan = session.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql)).scalar_one()[0]["Plan"]
    # There are no restore requests. Lookup should use the existing sparse
    # non-null range, not visit all ten thousand ordinary inventory records.
    assert plan["Shared Hit Blocks"] < 200


def test_region_change_after_claim_returns_unstarted_objects(session, monkeypatch):
    source, wave, obj, item = queued(session, 'region-change')
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    def clients(*_args):
        source.aws_connection_region.active = False
        session.flush()
        return None, None, None
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, *_args): pytest.fail('Desalinhamento não pode iniciar cópia')
    allocation = {'target': 1, 'effective_worker_cap': 1, 'observed_lane_mbps': 0,
                  'observed_per_raiju_mbps': 0, 'host_capacity_factor': 1,
                  'host_capacity_reason': 'test', 'marginal_gain_mbps': 0, 'reason': 'test'}
    monkeypatch.setattr(worker, 'aws_clients', clients)
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    worker.transfer_continuous(session, task, settings)
    assert task.state == main.TaskState.READY and task.attempts == 0
    assert item.state == main.TransferQueueState.READY and item.lease_owner is None
    assert obj.state == main.ObjectState.RESTORED
    assert not session.scalar(select(func.count(main.TransferLaneSegment.id)))


def test_region_change_preserves_started_copy_and_returns_next_reservation(session, monkeypatch):
    source, wave, obj, item = queued(session, 'region-running')
    _, _, second_obj, second_item = queued(session, 'region-waiting', source=source)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 2
    settings.continuous_transfer_batch_max_bytes = 2
    session.commit()
    started = []
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            started.append(object_id)
            assert len(started) == 1
            if session.bind.dialect.name == 'postgresql':
                # A different transaction changes the profile while the
                # dispatcher still has its original ORM instance cached.
                with sessionmaker(bind=session.bind).begin() as other:
                    other.get(main.AwsConnectionRegion, source.aws_connection_region_id).active = False
                assert source.aws_connection_region.active is True
            else:
                source.aws_connection_region.active = False
                session.flush()
            return Future()
    def finish(futures, **_kwargs):
        future = next(iter(futures))
        completed = session.get(main.ObjectRecord, started[0])
        completed.state = main.ObjectState.TRANSFERRED
        completed.transferred_at = datetime.now(timezone.utc)
        session.flush()
        future.set_result(None)
        return {future}, set()
    allocation = {'target': 2, 'effective_worker_cap': 2, 'observed_lane_mbps': 0,
                  'observed_per_raiju_mbps': 0, 'host_capacity_factor': 1,
                  'host_capacity_reason': 'test', 'marginal_gain_mbps': 0, 'reason': 'test'}
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', finish)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=2, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (2, None))
    worker.transfer_continuous(session, task, settings)
    assert len(started) == 1
    session.expire_all()
    assert session.get(main.ObjectRecord, started[0]).state == main.ObjectState.TRANSFERRED
    waiting = item if item.object_id != started[0] else second_item
    assert waiting.state == main.TransferQueueState.READY and waiting.lease_owner is None
    assert task.state == main.TaskState.READY and task.attempts == 0
    assert session.scalar(select(func.count(main.TransferLaneSegment.id))) == 1


def test_region_change_returns_reserved_multipart_handoff(session, monkeypatch):
    source, wave, obj, item = queued(session, 'handoff-running')
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 1
    settings.continuous_transfer_batch_max_bytes = 1
    session.commit()
    pending, reservation, rounds = [], [], []
    class Executor:
        def __init__(self, **_kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_args): pass
        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            assert not pending, 'Handoff bloqueado não deve iniciar'
            future = Future()
            pending.append((future, object_id))
            return future
    def finish(futures, **_kwargs):
        rounds.append(1)
        if len(rounds) == 1:
            _, _, urgent_obj, urgent = queued(session, 'handoff-urgent', source=source, score=100)
            urgent_obj.multipart_upload_id = 'existing-upload'
            reservation.append((urgent_obj, urgent))
            session.flush()
            return set(), set(futures)
        assert session.scalar(select(func.count(main.Event.id)).where(
            main.Event.kind == 'CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_RESERVED')) == 1
        if session.bind.dialect.name == 'postgresql':
            with sessionmaker(bind=session.bind).begin() as other:
                other.get(main.AwsConnectionRegion, source.aws_connection_region_id).active = False
        else:
            source.aws_connection_region.active = False
        future, object_id = pending.pop()
        completed = session.get(main.ObjectRecord, object_id)
        completed.state = main.ObjectState.TRANSFERRED
        completed.transferred_at = datetime.now(timezone.utc)
        session.flush()
        future.set_result(None)
        return {future}, set()
    allocation = {'target': 1, 'effective_worker_cap': 1, 'observed_lane_mbps': 0,
                  'observed_per_raiju_mbps': 0, 'host_capacity_factor': 1,
                  'host_capacity_reason': 'test', 'marginal_gain_mbps': 0, 'reason': 'test'}
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', finish)
    # Keep priorities deterministic; reservation and handoff target selection
    # themselves run the actual database-backed implementation.
    monkeypatch.setattr(worker, 'refresh_transfer_queue_priorities', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_args: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=1, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (1, None))
    worker.transfer_continuous(session, task, settings)
    urgent_obj, urgent = reservation[0]
    assert urgent.state == main.TransferQueueState.MULTIPART_RESUME
    assert urgent.lease_owner is None and urgent.attempts == 0
    assert urgent_obj.multipart_upload_id == 'existing-upload'
    assert task.state == main.TaskState.READY
    assert not session.scalar(select(func.count(main.Event.id)).where(
        main.Event.kind == 'CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_EXECUTED'))


def test_executor_error_releases_transaction_before_join(session):
    with pytest.raises(RuntimeError, match='dispatcher'):
        with worker.dispatch_boundary(session):
            session.execute(text('SELECT 1'))
            raise RuntimeError('dispatcher')
    assert not session.in_transaction()


def test_steady_express_retry_is_bounded_and_never_overrides_risk():
    gate = worker.ExpressOpportunity()
    def delay(now, released=False, measurement='OBSERVED', key=(154, 42), steady=True):
        return gate.retry(key, now, released=released, steady=steady,
                          reason='UNAVAILABLE', measurement=measurement)
    assert delay(200) == 0
    assert delay(201, True, 'AT_RISK') == 0
    assert delay(202, True) == 15
    assert delay(207) == 10
    assert delay(208, key=(154, 43)) == 0
    assert delay(209, measurement='AT_RISK') == 0
    assert delay(212) == 5
    assert delay(217, True) == 0
    assert delay(262, True, steady=False) == 5


def test_claim_retry_budget_only_escalates_for_same_wave_and_file():
    gate = worker.ExpressOpportunity()
    assert gate.retryable_claim(dict(cause='PUBLICATION_LOCK_BUSY', measurement='OBSERVED'))
    assert not gate.retryable_claim(dict(cause='PUBLICATION_CHANGED', measurement='AT_RISK'))
    for cause in ('RESTORE_RISK', 'PUBLICATION_INVALIDATED', 'AUTH_BLOCKED', 'DRAINING', None):
        assert not gate.retryable_claim(dict(cause=cause, measurement='OBSERVED'))
    gate.last_rejected = (154, 42)
    assert sum(gate.claim_delays((154, 42))) == pytest.approx(2.6)
    assert sum(gate.claim_delays((154, 43))) == pytest.approx(.85)
    assert sum(gate.claim_delays((155, 42))) == pytest.approx(.85)


def test_express_retries_final_claim_before_ordinary_refill(session, monkeypatch):
    test_real_dispatch_loop_fills_then_finishes_its_cohort_and_hands_off(
        session, monkeypatch, 3, 2, 'express-claim')


def test_small_express_client_is_bounded_and_scoped(session, monkeypatch):
    source, wave, _, _ = queued(session, 'small-p0')
    cache = {}
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (object(), None, None))
    def open_client(identity):
        return worker.lane_client(session, None, source, express_cache=cache, wave_id=identity)[0]
    first = open_client(wave.id)
    assert open_client(wave.id) is first
    assert open_client(wave.id + 1) is not first
    second = open_client(wave.id)
    cache['until'] = 0
    assert open_client(wave.id) is not second
    third = open_client(wave.id)
    source.aws_connection.secret_ocid = 'rotated-test-reference'
    assert open_client(wave.id) is not third


def test_express_wins_next_released_slot(session, monkeypatch):
    test_real_dispatch_loop_fills_then_finishes_its_cohort_and_hands_off(
        session, monkeypatch, 3, 2, 'express')


def test_express_rechecks_released_slot_after_refresh(session, monkeypatch):
    test_real_dispatch_loop_fills_then_finishes_its_cohort_and_hands_off(
        session, monkeypatch, 3, 2, 'express-refresh')


@pytest.mark.parametrize("initial_objects", [1, 3])
@pytest.mark.parametrize("competitor_after", [None, 0, 2])
@pytest.mark.parametrize("lane_case", ["ordinary-to-restored", "ordinary-to-safe-restore",
                                       "restored-keeps-ordinary", "restored-to-earlier-restore", "ordinary-to-ordinary"])
def test_real_dispatch_loop_fills_then_finishes_its_cohort_and_hands_off(
        session, monkeypatch, initial_objects, competitor_after, lane_case):
    """Execute the real dispatch/settlement loop with deterministic futures.

    Cloud calls and capacity sensing are replaced; queue claims, transitions,
    leases, handoff decisions and next-task selection use the real database.
    A competitor can become available while the current task is already busy.
    """
    restored = lane_case in ("restored-keeps-ordinary", "restored-to-earlier-restore")
    source, anchor, _, _ = queued(session, "busy-source", restored=restored, expires=restored)
    for index in range(11):
        queued(session, f"backlog-{index}", source=source, restored=restored, expires=restored)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = initial_objects
    settings.continuous_transfer_batch_max_bytes = initial_objects
    task = main.Task(wave_id=anchor.id, kind="TRANSFER_CONTINUOUS", state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    session.commit()
    started, pending, waits, competitor, yield_at = [], {}, [], [], []
    record_event = worker.event
    def observe_event(*args, **kwargs):
        if args[1] == 'CONTINUOUS_TRANSFER_SOURCE_YIELD':
            yield_at.append(len(started))
        return record_event(*args, **kwargs)
    monkeypatch.setattr(worker, 'event', observe_event)

    def add_competitor():
        temporary = lane_case in ("ordinary-to-restored", "restored-to-earlier-restore", "ordinary-to-safe-restore")
        restored_source, restored_wave, _, item = queued(session, "competitor", restored=temporary, expires=temporary)
        if lane_case in ('express', 'express-refresh', 'express-claim'):
            from app import express_import as p, express_import_authority as auth
            p.active.create(session.connection(), checkfirst=True)
            session.execute(insert(p.active).values(slot=1, run_id=76, wave_id=restored_wave.id))
            monkeypatch.setattr(worker.express_priority, 'ui_build', lambda: True)
            if lane_case == 'express-claim':
                def retry_wait(delay):
                    assert not session.in_transaction()
                    assert len(pending) == 2
                    assert delay in (.1, .25)
                    return False
                monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', retry_wait)
            failures = ['PUBLICATION_LOCK_BUSY', 'PUBLICATION_CHANGED']
            def eligible(db, ids, now, **kw):
                if lane_case == 'express-claim' and kw.get('claim') and item.source_id in ids and failures:
                    from app.express_admission_trace import note
                    note(cause=failures.pop(0))
                    return None
                if lane_case == 'express-refresh' and 'holds' in kw and len(waits) in (2, 3):
                    kw['holds'].append((restored_wave.id, item.id, 'STALE_SAMPLES', now))
                    return None
                return item if item.source_id in ids and item.state == 'READY' else None
            monkeypatch.setattr(auth, 'candidate', eligible)
            monkeypatch.setattr(worker.express_priority, 'candidate', eligible)
        if lane_case == "ordinary-to-safe-restore":
            item.predicted_transfer_seconds = 30
        if lane_case == "restored-to-earlier-restore":
            item.restore_expires_at -= timedelta(days=1)
        session.add(main.Task(wave_id=restored_wave.id, kind="TRANSFER_CONTINUOUS"))
        session.commit()
        competitor.append((restored_source.id, item.id, len(started)))

    if competitor_after == 0:
        add_competitor()

    class Executor:
        def __init__(self, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            assert not pending

        def submit(self, _function, _s3, _namespace, _bucket, _destination, object_id, *_args):
            assert len(pending) < 3, "one physical lane must keep its concurrency ceiling"
            future = Future()
            pending[future] = object_id
            started.append(object_id)
            assert len(started) <= 13, "dispatcher must terminate instead of refilling forever"
            return future

    def complete_one(futures, **_kwargs):
        assert not session.in_transaction()
        waits.append(len(pending))
        # The timeout path must fill a byte-bounded initial batch first.
        if len(waits) == 1 and initial_objects == 1:
            return set(), set(futures)
        if competitor_after == 2 and len(waits) == 2:
            add_competitor()
        if lane_case == 'express-refresh' and len(waits) in (3, 4):
            assert len(pending) == 2
            return set(), set(futures)
        future = next(iter(futures))
        obj = session.get(main.ObjectRecord, pending.pop(future))
        obj.state = main.ObjectState.TRANSFERRED
        obj.transferred_at = datetime.now(timezone.utc)
        session.commit()
        future.set_result(None)
        return {future}, set(futures) - {future}

    allocation = {"target": 3, "effective_worker_cap": 3, "observed_lane_mbps": 0,
                  "observed_per_raiju_mbps": 0, "host_capacity_factor": 1,
                  "host_capacity_reason": "test", "marginal_gain_mbps": 0, "reason": "test"}
    monkeypatch.setattr(worker, "ThreadPoolExecutor", Executor)
    monkeypatch.setattr(worker, "wait", complete_one)
    monkeypatch.setattr(worker, "worker_pause_requested", lambda: False)
    monkeypatch.setattr(worker, "aws_clients", lambda *_args: (None, None, None))
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", lambda: None)
    monkeypatch.setattr(worker, "resolve_object_storage_namespace", lambda *_args: ("test", None))
    monkeypatch.setattr(worker, "_continuous_raiju_worker_count", lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, "_continuous_aggregate_rate_sample", lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, "_continuous_operational_ceiling_mbps", lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, "_raiju_host_capacity", lambda *_args: SimpleNamespace(effective_cap=3, factor=1, reason="test"))
    monkeypatch.setattr(worker.LaneConcurrencyController, "desired_workers", lambda *_args, **_kwargs: (3, None))

    handoff = worker.transfer_continuous(session, task, settings)

    assert task.state == main.TaskState.SUCCEEDED
    assert not session.scalar(select(func.count(main.TransferQueueItem.id)).where(
        main.TransferQueueItem.state == main.TransferQueueState.LEASED))
    if competitor_after is None or lane_case in ("restored-keeps-ordinary", "ordinary-to-ordinary", "ordinary-to-safe-restore"):
        assert len(started) == (12 if competitor_after is None else 13)
        if competitor_after is None:
            assert not handoff
            assert not yield_at
        else:
            # Both queues have drained. No additional selection is needed.
            assert not handoff
            # A final handoff after all restored work was admitted is valid;
            # it must never drain a partial cohort while READY restores remain.
            assert all(amount == 12 for amount in yield_at)
            if lane_case == "ordinary-to-safe-restore":
                assert started[-1] == session.get(main.TransferQueueItem, competitor[0][1]).object_id
                assert not yield_at
    else:
        # Urgent work already waiting gets the first slot after the initial
        # batch, even if the owner has not filled all three workers yet.
        expected = initial_objects if competitor_after == 0 else max(3, competitor[0][2])
        # The competing restore still gets the first available slot.
        # Once admitted, the original backlog must use the other slots
        # instead of waiting for a second dispatcher.
        winner = session.get(main.TransferQueueItem, competitor[0][1])
        assert started[expected] == winner.object_id
        assert not handoff
        assert len(started) == len(set(started)) == 13
        assert max(waits) == 3  # initial slots were filled before yielding
        if lane_case in ('express', 'express-refresh', 'express-claim'):
            from app.diagnostic_evidence import express_slots
            if lane_case == 'express-claim':
                rows = list(reversed(express_slots(session)['rows']))
                retries = [r for r in rows if r['reason'] == 'CLAIM_RETRY']
                assert [r['opportunity_ms'] for r in retries] == [100, 250]
                assert [r['cause'] for r in retries] == ['PUBLICATION_LOCK_BUSY', 'PUBLICATION_CHANGED']
                assert any(r['reason'] == 'RESERVED' and r['claim_retry'] == 2 for r in rows)
            assert any(row['reason'] == 'RESERVED' and row['item_id'] == winner.id
                       for row in express_slots(session)['rows'])
        else:
            assert session.scalar(select(func.count(main.Event.id)).where(
                main.Event.kind == "CONTINUOUS_TRANSFER_SOURCE_YIELD")) == 1
        assert session.scalar(select(func.count(main.TransferQueueItem.id)).where(
            main.TransferQueueItem.source_id == source.id,
            main.TransferQueueItem.state == main.TransferQueueState.READY)) == 0
    if competitor:
        other = session.get(main.TransferQueueItem, competitor[0][1])
        assert other.state == main.TransferQueueState.TRANSFERRED
        batch = session.get(main.TransferDispatchBatch, other.dispatch_batch_id)
        assert batch.source_id == other.source_id and batch.task_id != task.id
        assert session.get(main.Task, batch.task_id).state == main.TaskState.SUCCEEDED


@pytest.mark.parametrize("mode", ["copy", "auth", "shutdown", "retry", "drain", "owner_done", "rotate", "urgent"])
def test_long_copy_lends_slots_without_sharing_aws_context(session, monkeypatch, mode):
    source, anchor, large, primary = queued(session, 'long-copy')
    large.size_bytes = primary.size_bytes = 10 * 1024**3
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    settings = main.runtime_settings(session)
    session.add(task)
    session.commit()
    competing = mode in ('rotate', 'urgent')
    other, wave, obj, first = queued(session, 'small-files', restored=competing, expires=competing)
    other.destination_bucket = 'other-destination'
    obj.size_bytes = first.size_bytes = 0
    small = [first]
    for i, size in enumerate([0, 0, 0, 115, 114, 115]):
        _, _, obj, item = queued(session, f'small-{i}', source=other, restored=competing, expires=competing)
        obj.size_bytes = item.size_bytes = size
        small.append(item)
    guest = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS')
    session.add(guest)
    if competing:
        monkeypatch.setattr(worker, 'SAFE_RESTORE_TURN', (2, 1000))
        # Exercise a conventional turn while the temporary backlog is still
        # nonempty, at the same reduced quantum as the guest handoff.
        monkeypatch.setattr(worker.transfer_resume_preference, 'DEADLINE_BATCHES', 2)
        for item in small:
            item.predicted_transfer_seconds = 30
        third, third_wave, third_obj, competitor = queued(session, 'third', restored=mode == 'urgent')
        third_task = main.Task(wave_id=third_wave.id, kind='TRANSFER_CONTINUOUS')
        if mode == 'urgent':
            third_task.available_at = datetime.now(timezone.utc) + timedelta(hours=1)
            competitor.restore_expires_at = datetime.now(timezone.utc) + timedelta(minutes=10)
            competitor.predicted_transfer_seconds = 30
        session.add(third_task)
    session.commit()
    pending, started = {}, []
    stopping = False
    def clients(settings, region, owner):
        if mode == 'auth' and owner.id == other.id:
            raise RuntimeError('guest setup failed')
        return owner.id, None, None

    class Executor:
        def __init__(self, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def submit(self, fn, client, namespace, bucket, destination, oid, *args):
            owner = source if oid == large.id else other
            if competing and oid == third_obj.id:
                owner = third
            assert (client, bucket, destination) == (owner.id, owner.s3_bucket, owner.destination_bucket)
            assert len(pending) < 2 and oid not in started
            if owner == other and mode != "owner_done":
                assert large.id in pending.values()
            future = Future()
            pending[future] = oid
            started.append(oid)
            return future

    waits = []
    def advance(futures, **kwargs):
        nonlocal stopping
        waits.append(len(futures))
        assert len(waits) <= 12
        if len(waits) == 1:
            return set(), set(futures)
        if mode == 'urgent' and len(waits) == 2:
            third_task.available_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        future = list(futures)[0 if mode == "owner_done" and len(waits) == 2 else -1]
        oid = pending.pop(future)
        obj = session.get(main.ObjectRecord, oid)
        if oid != large.id and mode == 'retry' and len(waits) == 2:
            future.set_exception(TimeoutError('temporary network timeout'))
        else:
            obj.state = main.ObjectState.TRANSFERRED
            obj.delivery_integrity_status = 'OCI_ACCEPTED'
            obj.transferred_at = datetime.now(timezone.utc)
            if mode == 'shutdown':
                stopping = True
            if mode == 'drain':
                other.continuous_transfer_drain_requested = True
            session.commit()
            future.set_result(worker.Delivery(oid, obj.size_bytes, obj.transferred_at))
        return {future}, set(futures)-{future}

    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'wait', advance)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: stopping)
    monkeypatch.setattr(worker, 'aws_clients', clients)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_: SimpleNamespace(effective_cap=2, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *a, **k: (2, None))
    worker.transfer_continuous(session, task, settings)
    session.expire_all()
    assert primary.state == main.TransferQueueState.TRANSFERRED
    assert not pending and not any(i.lease_token for i in small)
    assert guest.state != main.TaskState.RUNNING
    if mode == 'auth':
        assert started == [large.id] and guest.state == main.TaskState.READY
    elif competing:
        assert started.index(third_obj.id) == (3 if mode == 'rotate' else 2)
        assert len(started) == 9 and max(waits) == 2
        assert competitor.state == main.TransferQueueState.TRANSFERRED
        assert not competitor.lease_token and third_task.state == main.TaskState.SUCCEEDED
    elif mode in ('shutdown', 'drain'):
        assert len(started) == 2
        assert sum(i.state == main.TransferQueueState.READY for i in small) == 6
    else:
        assert len(started) == 8 and max(waits) == 2
        if mode == "owner_done":
            assert waits[2] == 2  # guest refills while its first copy is alive
        assert sum(i.state == main.TransferQueueState.TRANSFERRED for i in small) == (6 if mode == 'retry' else 7)
        assert sum(i.size_bytes for i in small) == 344
        if mode == 'retry':
            failed = next(item for item in small if item.object_id == started[1])
            assert failed.state == main.TransferQueueState.RETRY_WAIT and failed.retry_at


def test_handoff_probe_preserves_fairness_and_records_no_selection(session):
    source, _, _, current = queued(session, "current", restored=True, expires=True)
    other, other_wave, _, competitor = queued(session, "other", restored=True, expires=True)
    session.add(main.Task(wave_id=other_wave.id, kind="TRANSFER_CONTINUOUS"))
    # Exact equal urgency: the durable source/project selection history, not
    # a new fake probe decision, must give the next source its fair turn.
    competitor.restore_expires_at = current.restore_expires_at
    main.select_global_transfer_lane_candidate(session, {source.id, other.id})
    session.commit()
    before = list(session.execute(select(main.ProjectSchedulerState.project_id,
        main.ProjectSchedulerState.selection_count, main.ProjectSchedulerState.last_selected_at)))
    decisions = session.scalar(select(func.count(main.TransferLaneDecision.id)))
    events = session.scalar(select(func.count(main.Event.id)))
    for _ in range(3):
        assert worker.global_lane_has_competing_ready_item(session, source.id)
    assert list(session.execute(select(main.ProjectSchedulerState.project_id,
        main.ProjectSchedulerState.selection_count, main.ProjectSchedulerState.last_selected_at))) == before
    assert session.scalar(select(func.count(main.TransferLaneDecision.id))) == decisions
    assert session.scalar(select(func.count(main.Event.id))) == events


def test_nonurgent_restored_source_rotates_after_quantum(session):
    source, _, _, restored = queued(session, 'safe-restored', restored=True, expires=True)
    other, other_wave, _, ordinary = queued(session, 'waiting-ordinary')
    settings = main.runtime_settings(session)
    restored.predicted_transfer_seconds = 60
    session.add(main.Task(wave_id=other_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}).id == restored.id
    session.flush()
    assert not worker.global_lane_should_yield_after_fill(session, source.id, 64, 4, elapsed_seconds=31)
    assert not worker.global_lane_should_yield_after_fill(session, source.id, 512, 4, elapsed_seconds=119)
    pref = worker.transfer_resume_preference
    session.add_all(main.TransferDispatchBatch(source_id=source.id, reason=pref.DEADLINE_REASON)
                    for _ in range(pref.DEADLINE_BATCHES))
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, source.id, 512, 4, elapsed_seconds=119)
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False).id == ordinary.id


def test_expired_anchor_dispatches_only_eligible_sibling_before_standard_resume(session):
    owner, _, obj, resume = queued(session, 'standard-resume')
    resume.state = 'MULTIPART_RESUME'
    obj.multipart_upload_id = 'upload'
    session.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1, etag='part',
        size_bytes=1, checksum_sha256='receipt'))
    source, anchor, _, expired = queued(session, 'expired-anchor', restored=True, expires=True)
    anchor.status = 'RESTORE_REAPPROVAL_REQUIRED'
    expired.restore_expires_at = main.utcnow() - timedelta(minutes=1)
    _, _, _, sibling = queued(session, 'safe-sibling', source=source, restored=True, expires=True)
    sibling.predicted_transfer_seconds = 60
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state='READY')
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    assert worker.global_lane_has_competing_ready_item(session, owner.id)
    assert main.select_global_transfer_lane_candidate(session, {owner.id, source.id}).id == sibling.id
    task.state = 'RUNNING'
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=2) == [sibling]
    assert expired.state == 'REAPPROVAL_REQUIRED' and resume.state == 'MULTIPART_RESUME'
    assert obj.multipart_upload_id == 'upload'
    assert session.scalar(select(main.MultipartCheckpointPart.checksum_sha256).where(
        main.MultipartCheckpointPart.object_id == obj.id)) == 'receipt'


def test_same_source_rotation_admits_one_ordinary_unless_urgent(session):
    source, wave, _, timed = queued(session, 'temporary', restored=True, expires=True)
    _, _, _, permanent = queued(session, 'ordinary', source=source)
    pref = worker.transfer_resume_preference
    session.add_all(main.TransferDispatchBatch(source_id=source.id, reason=pref.DEADLINE_REASON)
                    for _ in range(pref.DEADLINE_BATCHES))
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    settings = main.runtime_settings(session)
    timed.predicted_transfer_seconds = 600
    timed.restore_expires_at = main.utcnow() + timedelta(minutes=15)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == timed.id
    timed.restore_expires_at = main.utcnow() + timedelta(days=3)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == permanent.id
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=2) == [permanent]
    session.flush()
    assert not pref.ordinary_due(session)


def test_urgent_restore_precedes_fairness_even_with_stale_score(session):
    import json
    source, _, _, restored = queued(session, 'urgent-stale', restored=True, expires=True, score=1)
    other, _, _, ordinary = queued(session, 'ordinary-aged', score=100)
    main.runtime_settings(session)
    restored.restore_expires_at = datetime.now(timezone.utc) + timedelta(minutes=15)
    restored.predicted_transfer_seconds = 600
    session.commit()
    for _ in range(3):
        assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}).id == restored.id
        session.flush()
    latest = session.scalar(select(main.TransferLaneDecision).order_by(main.TransferLaneDecision.id.desc()).limit(1))
    evidence = {row['wave_id']:row for row in json.loads(latest.candidates_json)}
    assert evidence[restored.wave_id]['selected'] and evidence[restored.wave_id]['slack_seconds'] < 0
    assert evidence[restored.wave_id]['expiry']
    assert not evidence[ordinary.wave_id]['selected']
    assert evidence[ordinary.wave_id]['rule'] == 'RESTORE_RISK'
    assert evidence[ordinary.wave_id]['slack_seconds'] is None
    from app.diagnostic_evidence import scheduling_samples
    snapshot = scheduling_samples(session, main.utcnow())
    samples = {row['wave_id']: row['examples'][0] for row in snapshot['rows']}
    assert samples[restored.wave_id]['slack_seconds'] < 0
    assert samples[ordinary.wave_id]['slack_seconds'] is None
    assert ordinary.state == main.TransferQueueState.READY


def test_unknown_restore_duration_is_conservatively_urgent(session):
    source, _, _, restored = queued(session, 'unknown-duration', restored=True, expires=True)
    other, _, _, _ = queued(session, 'ordinary-other')
    main.runtime_settings(session)
    restored.predicted_transfer_seconds = 0
    session.commit()
    for _ in range(2):
        assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}).id == restored.id
        session.flush()


def test_later_large_restore_prevents_rotation_to_ordinary(session):
    source, _, _, first = queued(session, 'early-small', restored=True, expires=True)
    _, _, _, large = queued(session, 'later-large', source=source, restored=True, expires=True)
    other, _, _, _ = queued(session, 'ordinary-waiting')
    main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    first.restore_expires_at, first.predicted_transfer_seconds = now + timedelta(hours=10), 60
    large.restore_expires_at, large.predicted_transfer_seconds = now + timedelta(hours=11), 10 * 3600
    session.commit()
    # Establish that ordinary work would win the non-urgent rotation.
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}).source_id == source.id
    session.flush()
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False).source_id == source.id


def test_later_large_urgent_restore_preempts_safe_restored_source(session):
    current, _, _, current_item = queued(session, 'safe-current', restored=True, expires=True)
    other, other_wave, _, first = queued(session, 'other-small', restored=True, expires=True)
    _, _, _, large = queued(session, 'other-large', source=other, restored=True, expires=True)
    main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    current_item.restore_expires_at, current_item.predicted_transfer_seconds = now + timedelta(hours=8), 60
    first.restore_expires_at, first.predicted_transfer_seconds = now + timedelta(hours=9), 60
    large.restore_expires_at, large.predicted_transfer_seconds = now + timedelta(hours=10), 9 * 3600
    session.add(main.Task(wave_id=other_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, current.id, 8, 8, elapsed_seconds=1)


def test_risk_bounds_reused_at_most_one_second_and_eligibility_is_fresh(session):
    current, _, _, current_item = queued(session, 'cache-current', restored=True, expires=True)
    other, other_wave, _, first = queued(session, 'cache-other', restored=True, expires=True)
    main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    current_item.restore_expires_at, current_item.predicted_transfer_seconds = now + timedelta(hours=8), 60
    first.restore_expires_at, first.predicted_transfer_seconds = now + timedelta(hours=9), 60
    session.add(main.Task(wave_id=other_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    clock = [0.0]
    cache = main.TransferRiskBoundsCache(clock=lambda: clock[0])
    queries = []
    def observe(_conn, _cursor, sql, _parameters, _context, _many):
        if 'min(transfer_queue_items.restore_expires_at)' in sql:
            queries.append(sql)
    engine = session.get_bind()
    event.listen(engine, 'before_cursor_execute', observe)
    try:
        assert not worker.global_lane_should_yield_after_fill(session, current.id, 8, 8,
            elapsed_seconds=1, risk_bounds_cache=cache)
        assert len(queries) == 2
        _, _, _, large = queued(session, 'cache-hidden', source=other, restored=True, expires=True)
        large.restore_expires_at, large.predicted_transfer_seconds = now + timedelta(hours=10), 9 * 3600
        session.commit()
        clock[0] = 0.5
        assert not worker.global_lane_should_yield_after_fill(session, current.id, 8, 8,
            elapsed_seconds=1, risk_bounds_cache=cache)
        assert len(queries) == 2
        other_wave.status = 'PAUSED'
        session.commit()
        assert not worker.global_lane_should_yield_after_fill(session, current.id, 8, 8,
            elapsed_seconds=1, risk_bounds_cache=cache)
        other_wave.status = 'TRANSFER_DRAINING'
        session.commit()
        clock[0] = 1.0
        assert worker.global_lane_should_yield_after_fill(session, current.id, 8, 8,
            elapsed_seconds=1, risk_bounds_cache=cache)
        assert len(queries) == 4
    finally:
        event.remove(engine, 'before_cursor_execute', observe)


def test_false_positive_bounds_do_not_postpone_real_urgent_source(session):
    safe, _, _, safe_first = queued(session, 'bound-safe-early', restored=True, expires=True)
    _, _, _, safe_large = queued(session, 'bound-safe-late', source=safe, restored=True, expires=True)
    urgent, _, _, urgent_first = queued(session, 'bound-urgent-early', restored=True, expires=True)
    _, _, _, urgent_item = queued(session, 'bound-actual-urgent', source=urgent, restored=True, expires=True)
    main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    safe_first.restore_expires_at, safe_first.predicted_transfer_seconds = now + timedelta(hours=8), 60
    safe_large.restore_expires_at, safe_large.predicted_transfer_seconds = now + timedelta(hours=20), 9 * 3600
    urgent_first.restore_expires_at, urgent_first.predicted_transfer_seconds = now + timedelta(hours=9), 60
    urgent_item.restore_expires_at, urgent_item.predicted_transfer_seconds = now + timedelta(hours=10), 7 * 3600
    session.commit()
    selected = main.select_global_transfer_lane_candidate(session, {safe.id, urgent.id}, now=now, record_decision=False)
    assert selected.source_id == urgent.id


def test_urgent_large_object_is_not_hidden_by_earlier_safe_expiry(session):
    source, anchor, _, earlier = queued(session, 'item-safe-earlier', restored=True, expires=True)
    _, _, _, urgent = queued(session, 'item-urgent-later', source=source, restored=True, expires=True)
    settings = main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    earlier.restore_expires_at, earlier.predicted_transfer_seconds = now + timedelta(hours=8), 60
    urgent.restore_expires_at, urgent.predicted_transfer_seconds = now + timedelta(hours=10), 7 * 3600
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    session.commit()
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
    assert [item.id for item in claimed] == [urgent.id]


def test_standard_claim_does_not_scan_expiry_risk(session):
    source, anchor, _, item = queued(session, 'ordinary-no-risk-scan')
    settings = main.runtime_settings(session)
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); session.commit()
    queries = []
    def observe(_conn, _cursor, sql, _parameters, _context, _many):
        if 'min(transfer_queue_items.restore_expires_at)' in sql:
            queries.append(sql)
    engine = session.get_bind()
    event.listen(engine, 'before_cursor_execute', observe)
    try:
        claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1,
                                                          risk_bounds_cache=main.TransferRiskBoundsCache())
        assert [row.id for row in claimed] == [item.id]
        assert queries == []
    finally:
        event.remove(engine, 'before_cursor_execute', observe)


def test_claimed_urgent_id_does_not_hide_next_urgent_object(session):
    source, anchor, _, safe = queued(session, 'successive-safe', restored=True, expires=True)
    _, _, _, first = queued(session, 'successive-urgent-first', source=source, restored=True, expires=True)
    _, _, _, second = queued(session, 'successive-urgent-second', source=source, restored=True, expires=True)
    settings = main.runtime_settings(session)
    now = datetime.now(timezone.utc)
    safe.restore_expires_at, safe.predicted_transfer_seconds = now + timedelta(hours=8), 60
    first.restore_expires_at, first.predicted_transfer_seconds = now + timedelta(hours=10), 8 * 3600
    second.restore_expires_at, second.predicted_transfer_seconds = now + timedelta(hours=10), 7 * 3600
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); session.commit()
    cache = main.TransferRiskBoundsCache(clock=lambda: 0.0)
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1, risk_bounds_cache=cache)
    assert [item.id for item in claimed] == [first.id]
    session.commit()
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1, risk_bounds_cache=cache)
    assert [item.id for item in claimed] == [second.id]


def test_urgent_candidates_can_be_reserved_as_a_bounded_group(session):
    source, anchor, _, safe = queued(session, 'batch-safe', restored=True, expires=True)
    _, _, _, first = queued(session, 'batch-urgent-first', source=source, restored=True, expires=True)
    _, _, _, second = queued(session, 'batch-urgent-second', source=source, restored=True, expires=True)
    settings = main.runtime_settings(session)
    settings.continuous_transfer_critical_batch_max_objects = 4
    settings.continuous_transfer_critical_batch_max_bytes = 100
    now = datetime.now(timezone.utc)
    safe.restore_expires_at, safe.predicted_transfer_seconds = now + timedelta(hours=8), 60
    first.restore_expires_at, first.predicted_transfer_seconds = now + timedelta(hours=10), 8 * 3600
    second.restore_expires_at, second.predicted_transfer_seconds = now + timedelta(hours=10), 7 * 3600
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); session.commit()
    result = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=2,
                                                     risk_bounds_cache=main.TransferRiskBoundsCache())
    assert [item.id for item in result] == [first.id, second.id]
    assert all(item.state == main.TransferQueueState.LEASED for item in result)
    assert safe.state == main.TransferQueueState.READY


def test_higher_priority_current_source_does_not_yield_to_a_losing_competitor(session):
    source, _, _, _ = queued(session, "high", restored=True, expires=True, score=90)
    other, other_wave, _, competitor = queued(session, "low", restored=True, expires=True, score=1)
    session.add(main.Task(wave_id=other_wave.id, kind="TRANSFER_CONTINUOUS"))
    competitor.restore_expires_at += timedelta(days=1)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False).source_id == source.id
    assert not worker.global_lane_has_competing_ready_item(session, source.id)
    assert not session.scalar(select(func.count(main.TransferLaneDecision.id)))


def test_handoff_probe_is_read_only_in_postgres(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL READ ONLY enforcement')
    source, _, _, _ = queued(session, 'restored-reader', restored=True, expires=True)
    _, other_wave, _, _ = queued(session, 'ordinary-reader', score=100)
    session.add(main.Task(wave_id=other_wave.id, kind="TRANSFER_CONTINUOUS"))
    session.commit()
    session.execute(text('SET TRANSACTION READ ONLY'))
    assert not worker.global_lane_has_competing_ready_item(session, source.id)
    assert not session.scalar(select(func.count(main.TransferLaneDecision.id)))


@pytest.mark.parametrize('expires', [False, True])
def test_restored_refill_precedes_ordinary_even_without_expiry(session, expires):
    source, _, _, _ = queued(session, 'restore-refill', restored=True, expires=expires, score=1)
    queued(session, 'normal-refill', score=100)
    assert not worker.global_lane_should_yield_after_fill(session, source.id, 8, 8)
    assert not session.scalar(select(func.count(main.TransferLaneDecision.id)))


def test_restored_handoff_probe_never_orders_a_large_ordinary_backlog(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL bounded handoff execution plans')
    ordinary, wave, _, _ = queued(session, 'large-normal', score=100)
    restored, _, _, _ = queued(session, 'restored-winner', restored=True, expires=True, score=1)
    session.add(main.Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS"))
    session.execute(main.ObjectRecord.__table__.insert(), [dict(id=i, source_id=ordinary.id,
        wave_id=wave.id, object_key=f'normal-{i}', size_bytes=1, state='RESTORED', storage_class='STANDARD')
        for i in range(1000, 11000)])
    session.execute(main.TransferQueueItem.__table__.insert(), [dict(source_id=ordinary.id,
        wave_id=wave.id, object_id=i, project_id=ordinary.migration_project_id, size_bytes=1, state='READY')
        for i in range(1000, 11000)])
    session.execute(text('ANALYZE objects'))
    session.execute(text('ANALYZE transfer_queue_items'))
    session.commit()
    session.execute(text('SET TRANSACTION READ ONLY'))
    queries = []
    def record(_connection, _cursor, sql, parameters, context, _many):
        if 'FROM transfer_queue_items JOIN waves' in sql:
            queries.append((sql, parameters, context.compiled_parameters[0]))
    connection = session.connection()
    event.listen(connection, 'before_cursor_execute', record)
    try:
        assert not worker.global_lane_has_competing_ready_item(session, restored.id)
    finally:
        event.remove(connection, 'before_cursor_execute', record)
    assert queries
    ordered = [(sql, parameters) for sql, parameters, compiled in queries if 'ORDER BY' in sql]
    assert ordered and all(compiled.get('source_id_1') != ordinary.id
        for sql, _parameters, compiled in queries if 'ORDER BY' in sql)
    for sql, parameters, _compiled in queries:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 200, plan


def test_urgent_probe_does_not_sort_competing_ordinary_backlog(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL bounded handoff execution plans')
    current, _, _, _ = queued(session, 'urgent-probe-current')
    ordinary, wave, _, _ = queued(session, 'urgent-probe-ordinary')
    session.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS'))
    session.execute(main.ObjectRecord.__table__.insert(), [dict(id=i, source_id=ordinary.id,
        wave_id=wave.id, object_key=f'ordinary-{i}', size_bytes=4096, state='RESTORED', storage_class='STANDARD')
        for i in range(1000, 11000)])
    session.execute(main.TransferQueueItem.__table__.insert(), [dict(source_id=ordinary.id,
        wave_id=wave.id, object_id=i, project_id=ordinary.migration_project_id, size_bytes=4096, state='READY')
        for i in range(1000, 11000)])
    session.execute(text('ANALYZE objects'))
    session.execute(text('ANALYZE transfer_queue_items'))
    session.commit()
    session.execute(text('SET TRANSACTION READ ONLY'))
    queries = []
    def record(_connection, _cursor, sql, parameters, _context, _many):
        if 'FROM transfer_queue_items JOIN waves' in sql:
            queries.append((sql, parameters))
    connection = session.connection()
    event.listen(connection, 'before_cursor_execute', record)
    try:
        assert not worker.global_lane_has_competing_ready_item(session, current.id, restored_only=True)
    finally:
        event.remove(connection, 'before_cursor_execute', record)
    assert queries and not any('ORDER BY' in sql for sql, _ in queries)
    for sql, parameters in queries:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 200, plan
