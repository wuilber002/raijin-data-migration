"""Local synthetic dispatcher comparison: no AWS, OCI or production data."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from statistics import median
import threading
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import event, text
from sqlalchemy.orm import sessionmaker

from app import main, real_worker as worker
from test_restored_transfer_priority import session, queued


@pytest.mark.parametrize('target,active,free,expected', [
    (4, 0, 3, 2), (4, 1, 2, 1), (4, 2, 1, 0), (3, 0, 1, 1), (3, 1, 2, 1),
])
def test_shared_capacity_is_work_conserving(target, active, free, expected):
    limit = worker.shared_guest_limit
    assert limit(target, active, free, owner_ready=True, protected=False) == expected
    assert limit(target, active, free, owner_ready=True, protected=True) == free
    assert limit(target, active, free, owner_ready=False, protected=False) == free


def test_running_restore_risk_precedes_owner_express_and_ready_rotation(session, monkeypatch):
    owner, _, _, normal = queued(session, 'owner')
    guest, wave, _, expiring = queued(session, 'guest', restored=True, expires=True)
    main.runtime_settings(session)
    now = main.utcnow()
    expiring.predicted_transfer_seconds = 120
    expiring.restore_expires_at = now + main.timedelta(minutes=20)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    session.commit()
    monkeypatch.setattr(worker.express_priority, 'candidate', lambda *a, **kw: normal)
    monkeypatch.setattr(worker.express_priority, 'dispatch_capable', lambda: True)
    assert worker.running_guest_needs_spare_slots(session, owner.id, guest.id, now,
                                                 guest_has_active_copy=True)
    assert not worker.global_lane_has_competing_ready_item(session, owner.id, now)
    task.state, task.available_at = 'READY', now
    session.commit()
    assert worker.global_lane_has_competing_ready_item(session, owner.id, now)
    assert not expiring.lease_token and not expiring.attempts


def test_idle_dispatch_watchdog_is_per_source_and_rate_limited():
    watch = worker.DispatchWatchdog()
    assert not watch.due(34, 0, busy=False)
    assert not watch.due(53, 0, busy=False)
    assert not watch.due(34, 119, busy=False)
    assert watch.due(34, 120, busy=False)
    assert not watch.due(34, 121, busy=False)
    assert not watch.due(53, 900, busy=True)
    assert not watch.due(53, 901, busy=False)
    assert watch.due(53, 1021, busy=False)


def test_owner_retry_cannot_hide_idle_running_guest():
    guest = SimpleNamespace(state='RUNNING')
    assert worker.shared_refill_due(guest, set(), 15, 15)
    assert not worker.shared_refill_due(guest, set(), 15, 14)
    assert not worker.shared_refill_due(guest, {123}, 0, 15)
    assert not worker.shared_refill_due(None, set(), 0, 15)


def test_running_guest_with_safe_restore_does_not_veto_surplus_slots(session, monkeypatch):
    owner, _, _, _ = queued(session, 'ordinary-owner')
    guest, wave, _, item = queued(session, 'restored-guest', restored=True, expires=True)
    now = main.utcnow()
    main.runtime_settings(session)
    item.restore_expires_at = now + main.timedelta(hours=24)
    item.predicted_transfer_seconds = 30
    session.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING'))
    session.commit()
    monkeypatch.setattr(worker.express_priority, 'PILOT_ENABLED', False)

    def needs_slots(active):
        return worker.running_guest_needs_spare_slots(
            session, owner.id, guest.id, now, guest_has_active_copy=active)

    assert needs_slots(False)  # Its first turn is still protected.
    assert not needs_slots(True)
    item.restore_expires_at = now + main.timedelta(minutes=15)
    session.commit()
    assert needs_slots(True)  # New expiry pressure still wins.
    item.restore_expires_at = now + main.timedelta(hours=24)
    session.commit()
    monkeypatch.setattr(worker.express_priority, 'candidate', lambda *_: item)
    assert needs_slots(True)  # An admitted Express candidate still wins.
    assert item.lease_token is None and item.attempts == 0


@pytest.fixture
def isolated_timing_poller(monkeypatch):
    # Each parameter has a fresh settings row but the real poller caches
    # the first worker's value until its next asynchronous update.
    poller = worker.TransferTimingSettingsPoller(interval=300)
    monkeypatch.setattr(worker, '_transfer_timing_settings', poller)
    try:
        yield
    finally:
        poller._stop.set()
        if poller._thread:
            poller._thread.join(timeout=5)


@pytest.mark.parametrize('refill_owner,express,guest_still_running', [
    (False, False, False), (True, False, False), (True, True, False), (True, False, True)])
def test_cross_source_delivery_before_long_copy_returns(session, monkeypatch, isolated_timing_poller, refill_owner, express,
                                                       guest_still_running):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Concurrent durable deliveries require PostgreSQL')
    owner, anchor, large, first = queued(session, 'large')
    large.size_bytes = first.size_bytes = 10 * 1024**3
    if express:
        from app import express_priority as priority, express_window_reservation
        from test_express_priority import prepare, snapshot
        from express_test_window import set_slack
        guest, wave, small, second, run, config = prepare(session)
        priority.freeze(session, wave, run, config, guest)
        small.size_bytes = 50_000_000_000
        main.enqueue_available_transfer_objects(session, wave)
        monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
        from express_test_grant import grant_dispatch
        grant_dispatch(monkeypatch)
        point = snapshot(main.utcnow())
        point['payload']['conservative_mbps'] = 80
        set_slack(point['payload'], 9000)
        monkeypatch.setattr(priority, 'published', lambda *a, **kw: point)
        express_window_reservation.metadata.create_all(session.connection())
        session.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    else:
        _, wave, small, second = queued(session, 'tiny')
        small.size_bytes = second.size_bytes = 344
    guest_id = wave.source_id
    if guest_still_running:
        _, _, _, backlog = queued(session, 'guest-backlog', source=wave.source, restored=True, expires=True)
        now = main.utcnow()
        for row in (second, backlog):
            row.restore_expires_at = now + main.timedelta(hours=24)
            row.predicted_transfer_seconds = 30
        backlog_id = backlog.id
        claim = worker.claim_continuous_transfer_batch

        def bounded_claim(db, candidate, *args, **kwargs):
            if candidate.id == guest_id:
                # Model the guest's bounded batch stopping after one item,
                # while it retains ordinary eligible work in the queue.
                if delivered.is_set():
                    return []
                if guest_started.is_set():
                    return []
                kwargs['max_items'] = 1
            return claim(db, candidate, *args, **kwargs)

        monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', bounded_claim)
    if refill_owner:
        # Introduce local work only after the guest's delivery. The sticky
        # yield flag previously left this slot idle until the large copy ended.
        _, _, extra, third = queued(session, 'extra', source=owner)
        third.state = main.TransferQueueState.RETRY_WAIT
        third.retry_at = datetime.now(timezone.utc) + main.timedelta(hours=1)
        monkeypatch.setattr(worker, 'global_lane_should_yield_after_fill', lambda *a, **kw: True)
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state='RUNNING',
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add_all([task, main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS')])
    settings = main.runtime_settings(session)
    settings.max_throughput_mbps = 100
    reports = []
    if guest_still_running:
        from app import transfer_timing
        settings.raiju_transfer_timing_enabled = True
        monkeypatch.setattr(transfer_timing, '_emit_console', reports.append)
    session.commit()
    big_id, tiny_id = large.id, small.id
    extra_id, third_id = (extra.id, third.id) if refill_owner else (None, None)
    factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    delivered, guest_started = threading.Event(), threading.Event()
    order = []
    def copy(client, namespace, bucket, destination, oid, rate, tags, part_size, rate_for, pool, **options):
        assert client == bucket
        assert bool(options.get('express_window')) == (express and oid == tiny_id)
        if oid == big_id:
            assert delivered.wait(30), 'large object had to finish first'
        else:
            assert oid == tiny_id or (refill_owner and oid == extra_id)
            assert 0 < rate_for(oid) + rate_for(big_id) <= 100 * 125000
        with factory.begin() as db:
            obj = db.get(main.ObjectRecord, oid)
            obj.state = main.ObjectState.TRANSFERRED
            obj.delivery_integrity_status = 'OCI_ACCEPTED'
            obj.transferred_at = datetime.now(timezone.utc)
            if refill_owner and oid == tiny_id:
                pending = db.get(main.TransferQueueItem, third_id)
                pending.state, pending.retry_at = main.TransferQueueState.READY, None
        if guest_still_running and oid == tiny_id:
            guest_started.set()
            assert delivered.wait(30), 'ordinary guest backlog vetoed an otherwise free slot'
        order.append(oid)
        if oid == (extra_id if refill_owner else tiny_id):
            delivered.set()
        return worker.Delivery(oid, obj.size_bytes, obj.transferred_at)
    monkeypatch.setattr(worker, 'transfer_object', copy)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda settings, region, owner: (owner.s3_bucket, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    cap = 3 if guest_still_running else 2
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_: SimpleNamespace(effective_cap=cap, factor=1, reason='test'))
    pulses = []
    real_pulse = worker.maintenance.worker_pulse
    ticks = iter(range(0, 100000, 16))
    monkeypatch.setattr(worker.maintenance, '_pulse_clock', lambda: next(ticks))
    monkeypatch.setitem(globals(), 'SessionLocal', factory)
    def observed_pulse(current):
        refreshed = real_pulse(current)
        if refreshed:
            pulses.append(True)
        return refreshed
    monkeypatch.setattr(worker.maintenance, 'worker_pulse', observed_pulse)
    @worker.maintenance.guarded_worker
    def dispatch(role='raiju'):
        return worker.transfer_continuous(session, task, settings)
    dispatch()
    assert pulses, 'The real long-running dispatcher must refresh its BUSY participation'
    session.expire_all()
    if guest_still_running:
        assert order[0] == extra_id and set(order) == {extra_id, tiny_id, big_id}
        assert session.get(main.TransferQueueItem, backlog_id).state == main.TransferQueueState.READY
        assert sum(row.get('shared_slot_starts', 0) for row in reports if row['source_id'] == owner.id) == 1
        assert any(row.get('shared_slot_refill_checks', 0) > 0 for row in reports if row['source_id'] == owner.id)
    else:
        assert order == ([tiny_id, extra.id, big_id] if refill_owner else [tiny_id, big_id])
    if refill_owner:
        assert third.state == main.TransferQueueState.TRANSFERRED and not third.lease_token
    assert first.state == second.state == main.TransferQueueState.TRANSFERRED
    assert not first.lease_token and not second.lease_token


def test_repeated_small_claims_on_large_queue(session):
    """Compare identical batches on both revisions; no wall-clock pass threshold."""
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL claim measurement')
    source, wave, _, _ = queued(session, 'claim-probe')
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    settings = main.runtime_settings(session)
    ids = range(1000, 11000)
    session.execute(main.ObjectRecord.__table__.insert(), [
        dict(id=i, source_id=source.id, wave_id=wave.id, object_key=str(i),
             size_bytes=4096, state='RESTORED', storage_class='STANDARD') for i in ids])
    session.execute(main.TransferQueueItem.__table__.insert(), [
        dict(source_id=source.id, wave_id=wave.id, object_id=i,
             project_id=source.migration_project_id, size_bytes=4096, state='READY') for i in ids])
    session.commit()
    window = worker.DispatchPriorityWindow()
    times, seen = [], set()
    for _ in range(10):
        start = time.perf_counter()
        batch = worker.claim_continuous_transfer_batch(
            session, source, settings, task, max_items=4, availability_cache=window)
        session.commit()
        times.append(1000 * (time.perf_counter() - start))
        assert len(batch) == 4
        seen.update(item.id for item in batch)
    assert len(seen) == 40
    print(f'CLAIM_10001 first_ms={times[0]:.1f} subsequent_median_ms={median(times[1:]):.1f}')


@pytest.mark.parametrize('row_count', [10000, 100000])
def test_nonurgent_rotation_risk_bound_cost(session, row_count):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL aggregate execution plan')
    source, wave, _, first = queued(session, 'risk-bound-restored', restored=True, expires=True)
    other, _, _, _ = queued(session, 'risk-bound-ordinary')
    main.runtime_settings(session)
    first.predicted_transfer_seconds = 60
    expires = first.restore_expires_at
    session.execute(main.ObjectRecord.__table__.insert(), [dict(id=i, source_id=source.id,
        wave_id=wave.id, object_key=f'risk-bound-{i}', size_bytes=4096, state='RESTORED', storage_class='DEEP_ARCHIVE')
        for i in range(1000, 1000 + row_count)])
    session.execute(main.TransferQueueItem.__table__.insert(), [dict(source_id=source.id,
        wave_id=wave.id, object_id=i, project_id=source.migration_project_id, size_bytes=4096, state='READY',
        restore_expires_at=expires, predicted_transfer_seconds=60) for i in range(1000, 1000 + row_count)])
    session.execute(text('ANALYZE transfer_queue_items'))
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {source.id, other.id}).source_id == source.id
    session.flush()
    captured = []
    def observe(_connection, _cursor, sql, parameters, _context, _many):
        if 'min(transfer_queue_items.restore_expires_at)' in sql:
            captured.append((sql, parameters))
    connection = session.connection()
    event.listen(connection, 'before_cursor_execute', observe)
    try:
        started = time.perf_counter()
        result = main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False)
        elapsed = time.perf_counter() - started
    finally:
        event.remove(connection, 'before_cursor_execute', observe)
    assert result.source_id == other.id
    assert len(captured) == 1
    plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[0][0], captured[0][1]).scalar_one()[0]
    print(f'SYNTHETIC_RISK_BOUND rows={row_count+1} selection_ms={elapsed*1000:.2f} '
          f'query_ms={plan["Execution Time"]:.2f} '
          f'blocks={plan["Plan"].get("Shared Hit Blocks", 0)+plan["Plan"].get("Shared Read Blocks", 0)}')
    cache = main.TransferRiskBoundsCache(clock=lambda: 0.0)
    captured.clear()
    event.listen(connection, 'before_cursor_execute', observe)
    try:
        main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False,
                                                   risk_bounds_cache=cache)
        started = time.perf_counter()
        for _ in range(5):
            result = main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False,
                                                               risk_bounds_cache=cache)
        cached_elapsed = time.perf_counter() - started
    finally:
        event.remove(connection, 'before_cursor_execute', observe)
    assert result.source_id == other.id
    assert len(captured) == 1  # first read populates; five probes reuse it
    print(f'SYNTHETIC_RISK_CACHE rows={row_count+1} repeats=5 '
          f'mean_selection_ms={cached_elapsed*200:.2f} aggregate_queries={len(captured)}')
    first.predicted_transfer_seconds = 4 * 86400
    session.commit()
    cache.clock = lambda: 1.0
    started = time.perf_counter()
    urgent = main.select_global_transfer_lane_candidate(session, {source.id, other.id}, record_decision=False,
                                                        risk_bounds_cache=cache)
    urgent_elapsed = time.perf_counter() - started
    assert urgent.source_id == source.id
    print(f'SYNTHETIC_CONFIRMED_RISK rows={row_count+1} selection_ms={urgent_elapsed*1000:.2f}')


def _measure_replan(session, source_id, task, settings, monkeypatch, legacy_lock):
    """Same planner and dispatcher, varying only the lock held during history."""
    run = main.DynamicPipelineRun(source_id=source_id, status='SCHEDULED', scheduled_restores=True,
        planner_version=main.CONTINUOUS_LANE_FORECAST_VERSION, target_max_bytes=1024,
        target_transfer_seconds=3600, max_objects=100, restore_horizon_waves=2,
        restore_days=4, restore_tier='BULK')
    session.add(run)
    session.flush()
    session.add(main.Wave(source_id=source_id, pipeline_run_id=run.id, name='forecast',
        max_bytes=1024, restore_days=4, restore_tier='BULK', status='RESTORING'))
    session.commit()
    factory = sessionmaker(bind=session.bind)
    entered = threading.Event()
    timings, claims, futures = {}, [], []
    original_claim = worker.claim_continuous_transfer_batch
    original_history = main.transfer_history_profiles

    def history(reader, *args):
        entered.set()
        deadline = time.monotonic() + 0.8
        waits = []
        while time.monotonic() < deadline:
            if reader.scalar(text('SELECT :holder = ANY(pg_blocking_pids(:waiter))'), pids):
                waits.append(time.monotonic())
            time.sleep(.015)
        timings['blocked_s'] = waits[-1] - waits[0] if waits else 0
        return original_history(reader, *args)

    def plan():
        start = time.monotonic()
        with factory.begin() as planner:
            pids['holder'] = planner.scalar(text('SELECT pg_backend_pid()'))
            if legacy_lock:
                main.wave_configurations.lock_source(planner, source_id)
            main.replan_dynamic_pipeline(planner, planner.get(main.RuntimeSettings, 1), _source_id=source_id)
            publication = planner.info['replan_evidence'][0]['publication_started']
        end = time.monotonic()
        timings['unit_s'] = end - start
        timings['fenced_s'] = end - (start if legacy_lock else publication)

    pids = {}
    def claim(current, *args, **kwargs):
        if not futures:
            pids['waiter'] = current.scalar(text('SELECT pg_backend_pid()'))
            futures.append(pool.submit(plan))
            assert entered.wait(10)
        start = time.monotonic()
        result = original_claim(current, *args, **kwargs)
        claims.append(time.monotonic() - start)
        return result

    monkeypatch.setattr(main, 'transfer_history_profiles', history)
    monkeypatch.setattr(worker, 'claim_continuous_transfer_batch', claim)
    with ThreadPoolExecutor(max_workers=1) as pool:
        start = time.perf_counter()
        worker.transfer_continuous(session, task, settings)
        elapsed = time.perf_counter() - start
        futures[0].result(timeout=10)
    confirmed = session.query(main.TransferLaneSegment.queue_item_id).filter_by(
        source_id=source_id, exit_reason='OCI delivery accepted with cryptographic evidence').distinct().count()
    print(f'REPLAN legacy_lock={legacy_lock} times={timings} first_claim_s={claims[0]:.3f} '
          f'confirmed={confirmed} per_min={confirmed*60/elapsed:.1f}')
    assert confirmed == 8
    assert (timings['blocked_s'] > 0) == legacy_lock
    return elapsed


@pytest.mark.parametrize('fault', ['none', 'timeout', 'shutdown', 'old_lock', 'new_lock'])
def test_mixed_size_concurrent_copies_complete_and_measure_occupancy(session, monkeypatch, fault):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Parallel copies require the isolated PostgreSQL fixture')
    source, anchor, first, _ = queued(session, 'mixed-sizes', restored=True, expires=True)
    objects = [first]
    for index in range(7):
        _, _, obj, _ = queued(session, f'mixed-sizes-{index}', source=source, restored=True, expires=True)
        objects.append(obj)
    sizes = [4096, 8192, 16384, 32768, 8*1024**2, 16*1024**2, 32*1024**2, 64*1024**2]
    for obj, size in zip(objects, sizes):
        obj.size_bytes = size
        queue = session.query(main.TransferQueueItem).filter_by(object_id=obj.id).one()
        queue.size_bytes = size
    settings = main.runtime_settings(session)
    settings.continuous_transfer_batch_max_objects = 4
    settings.continuous_transfer_batch_max_bytes = 128*1024**2
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add(task); session.commit()
    source_id = source.id
    fault_object_id = first.id
    factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    lock = threading.Lock()
    counts = {'active':0, 'max':0, 'completed':0, 'area':0.0, 'last':None, 'shutdown':False}
    def tick():
        now = time.perf_counter()
        if counts['last'] is not None:
            counts['area'] += counts['active'] * (now-counts['last'])
        counts['last'] = now
    def fake_copy(_s3, _namespace, _bucket, _destination, object_id, *_args):
        with lock:
            tick()
            counts['active'] += 1
            counts['max'] = max(counts['max'], counts['active'])
        try:
            with factory() as copy_session:
                obj = copy_session.get(main.ObjectRecord, object_id)
                time.sleep(.04 if obj.size_bytes < 1024**2 else .16)
                if object_id == fault_object_id and fault in ('timeout', 'shutdown'):
                    if fault == 'shutdown':
                        with lock: counts['shutdown'] = True
                        raise worker.GracefulWorkerShutdown('synthetic checkpoint')
                    raise TimeoutError('synthetic timeout')
                obj.state = main.ObjectState.TRANSFERRED
                obj.transferred_at = datetime.now(timezone.utc)
                obj.delivery_integrity_status = 'OCI_ACCEPTED'
                copy_session.commit()
            with lock: counts['completed'] += 1
            return worker.Delivery(object_id, obj.size_bytes, obj.transferred_at)
        finally:
            with lock:
                tick()
                counts['active'] -= 1
    original_priority = worker.refresh_transfer_queue_priorities
    def priority(*args, **kwargs):
        time.sleep(.03)
        return original_priority(*args, **kwargs)
    original_reconcile = worker.reconcile_continuous_source_waves
    def reconcile(*args, **kwargs):
        time.sleep(.03)
        return original_reconcile(*args, **kwargs)
    monkeypatch.setattr(worker, 'transfer_object', fake_copy)
    monkeypatch.setattr(worker, 'refresh_transfer_queue_priorities', priority)
    monkeypatch.setattr(worker, 'reconcile_continuous_source_waves', reconcile)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: counts['shutdown'])
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    allocation = {'target':4, 'effective_worker_cap':4, 'observed_lane_mbps':0,
                  'observed_per_raiju_mbps':0, 'host_capacity_factor':1,
                  'host_capacity_reason':'test', 'marginal_gain_mbps':0, 'reason':'test'}
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=4, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (4, None))
    if fault in ('old_lock', 'new_lock'):
        elapsed = _measure_replan(session, source_id, task, settings, monkeypatch, fault == 'old_lock')
    else:
        session.expire_on_commit = True
        started = time.perf_counter()
        worker.transfer_continuous(session, task, settings)
        elapsed = time.perf_counter() - started
    print(f'SYNTHETIC_MIXED objects={counts["completed"]} elapsed_s={elapsed:.3f} '
          f'objects_per_s={counts["completed"]/elapsed:.2f} max_active={counts["max"]} '
          f'mean_active={counts["area"]/elapsed:.2f} bytes={sum(sizes)} source={source_id}')
    session.expire_all()
    failed_item = session.query(main.TransferQueueItem).filter_by(object_id=fault_object_id).one()
    assert not session.query(main.TransferQueueItem).filter_by(
        source_id=source_id, state=main.TransferQueueState.LEASED).count()
    if fault in ('none', 'old_lock', 'new_lock'):
        assert counts['completed'] == len(sizes)
        assert session.query(main.TransferLaneSegment).filter_by(
            source_id=source_id, exit_reason="OCI delivery accepted with cryptographic evidence").count() == len(sizes)
        assert not session.query(main.TransferDispatchBatch).filter_by(
            source_id=source_id, state='CLAIMED').count()
        assert counts['max'] > 1
        assert task.state == main.TaskState.SUCCEEDED
    elif fault == 'timeout':
        assert failed_item.state == main.TransferQueueState.RETRY_WAIT
        assert failed_item.retry_at is not None
    else:
        assert failed_item.state == main.TransferQueueState.READY
        assert task.state == main.TaskState.READY
        counts['shutdown'] = False
        fault = 'none'
        resumed = worker.claim_task(session, 120, frozenset({'TRANSFER_CONTINUOUS'}))
        assert resumed and resumed.id == task.id
        worker.transfer_continuous(session, resumed, settings)
        assert resumed.state == main.TaskState.SUCCEEDED
        assert counts['completed'] == len(sizes)
        assert session.query(main.TransferQueueItem).filter_by(
            source_id=source_id, state=main.TransferQueueState.TRANSFERRED).count() == len(sizes)


@pytest.mark.parametrize('async_completion', [False, True])
@pytest.mark.parametrize('full_drain', [False, True])
@pytest.mark.parametrize('small_count', [24, 96])
def test_two_source_small_object_cohort_measurement(session, monkeypatch, full_drain, small_count, async_completion):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Parallel copies require the isolated PostgreSQL fixture')
    reports = []
    timing_class = worker.TransferTiming
    monkeypatch.setattr(worker, 'TransferTiming', lambda source_id, **kwargs:
                        timing_class(source_id, emit=reports.append, enabled=True))
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(start=lambda _initial: None, enabled=True))
    source, anchor, _, _ = queued(session, 'small-current')
    for index in range(small_count - 1):
        queued(session, f'small-current-{index}', source=source)
    session.query(main.ObjectRecord).filter_by(source_id=source.id).update({'size_bytes':4096})
    session.query(main.TransferQueueItem).filter_by(source_id=source.id).update({'size_bytes':4096})
    _, other_wave, _, _ = queued(session, 'small-competitor')
    task = main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS', state=main.TaskState.RUNNING,
                     worker_id=worker.WORKER_ID, attempts=1)
    session.add_all([task, main.Task(wave_id=other_wave.id, kind='TRANSFER_CONTINUOUS')])
    settings = main.runtime_settings(session)
    session.commit()
    source_id = source.id
    factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    lock = threading.Lock()
    counts = {'active':0, 'max':0, 'completed':0, 'area':0.0, 'last':None}
    def tick():
        now = time.perf_counter()
        if counts['last'] is not None:
            counts['area'] += counts['active'] * (now-counts['last'])
        counts['last'] = now
    def fake_copy(_s3, _namespace, _bucket, _destination, object_id, *_args):
        with lock:
            tick(); counts['active'] += 1; counts['max'] = max(counts['max'], counts['active'])
        try:
            time.sleep(.04)
            with factory.begin() as copy_session:
                obj = copy_session.get(main.ObjectRecord, object_id)
                obj.state = main.ObjectState.TRANSFERRED
                obj.transferred_at = datetime.now(timezone.utc)
                obj.delivery_integrity_status = 'OCI_ACCEPTED'
            with lock: counts['completed'] += 1
            if async_completion:
                return worker.Delivery(object_id, obj.size_bytes, obj.transferred_at)
        finally:
            with lock:
                tick(); counts['active'] -= 1
    monkeypatch.setattr(worker, 'transfer_object', fake_copy)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    allocation = {'target':4, 'effective_worker_cap':4, 'observed_lane_mbps':0,
                  'observed_per_raiju_mbps':0, 'host_capacity_factor':1,
                  'host_capacity_reason':'test', 'marginal_gain_mbps':0, 'reason':'test'}
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_args, **_kwargs: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_args, **_kwargs: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_args, **_kwargs: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(
        effective_cap=getattr(worker.ObjectRate, 'test_cap', 4), factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_args, **_kwargs: (4, None))
    started = time.perf_counter()
    worker.transfer_continuous(session, task, settings)
    if full_drain:
        for _ in range(small_count + 5):
            if counts['completed'] == small_count + 1:
                break
            next_task = worker.claim_task(session, 120, worker.RAIJU_TASK_KINDS)
            assert next_task is not None, 'eligible work must have a dispatcher'
            session.commit()
            worker.transfer_continuous(session, next_task, settings)
        assert counts['completed'] == small_count + 1
    elapsed = time.perf_counter() - started
    print(f'SYNTHETIC_TWO_SOURCE async={async_completion} objects={counts["completed"]} elapsed_s={elapsed:.3f} '
          f'objects_per_min={counts["completed"]*60/elapsed:.2f} max_active={counts["max"]} '
          f'mean_active={counts["area"]/elapsed:.2f}')
    claims = [row['phases']['claim'] for row in reports if 'claim' in row['phases']]
    if claims:
        print(f'SYNTHETIC_CLAIM count={sum(row["count"] for row in claims)} '
              f'mean_ms={sum(row["sum_ms"] for row in claims)/sum(row["count"] for row in claims):.2f}')
    session.expire_all()
    assert not session.query(main.TransferQueueItem).filter_by(
        source_id=source_id, state=main.TransferQueueState.LEASED).count()
    assert task.state == main.TaskState.SUCCEEDED
    assert 0 < counts['completed'] <= small_count + 1
    assert counts['max'] <= getattr(worker.ObjectRate, 'test_cap', 4)
    assert counts['completed'] == session.query(main.TransferQueueItem).filter_by(
        state=main.TransferQueueState.TRANSFERRED).count()


def test_real_dispatch_probes_one_slot_after_small_delivery_windows(session, monkeypatch):
    # Drive the clock from committed deliveries, not CI wall time. Leave
    # capacity above the four-slot baseline for the actual dispatcher.
    decisions = []
    class Measured(worker.ObjectRate):
        test_cap = 5

        def decide(self, now, base, ceiling, eligible):
            clock = (self.started or 0) + (self.WINDOW if self.count >= 8 else 0)
            target, reason = super().decide(clock, base, ceiling, eligible)
            if reason:
                decisions.append((target, reason))
            return target, reason
    monkeypatch.setattr(worker, 'ObjectRate', Measured)
    test_two_source_small_object_cohort_measurement(session, monkeypatch, False, 96, True)
    assert any(target == 5 and 'probe at' in reason for target, reason in decisions)
    assert session.query(main.TransferDispatchBatch).filter_by(worker_target=5).count() > 0
