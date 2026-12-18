"""Local synthetic dispatcher comparison: no AWS, OCI or production data."""
from datetime import datetime, timezone
import threading
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import event, text
from sqlalchemy.orm import sessionmaker

from app import main, real_worker as worker
from test_restored_transfer_priority import session, queued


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


@pytest.mark.parametrize('fault', ['none', 'timeout', 'shutdown'])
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
                if object_id == fault_object_id and fault != 'none':
                    if fault == 'shutdown':
                        with lock: counts['shutdown'] = True
                        raise worker.GracefulWorkerShutdown('synthetic checkpoint')
                    raise TimeoutError('synthetic timeout')
                obj.state = main.ObjectState.TRANSFERRED
                obj.transferred_at = datetime.now(timezone.utc)
                copy_session.commit()
            with lock: counts['completed'] += 1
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
    if fault == 'none':
        assert counts['completed'] == len(sizes)
        assert counts['max'] > 1
        assert task.state == main.TaskState.SUCCEEDED
    elif fault == 'timeout':
        assert failed_item.state == main.TransferQueueState.RETRY_WAIT
        assert failed_item.retry_at is not None
    else:
        assert failed_item.state == main.TransferQueueState.READY
        assert task.state == main.TaskState.READY


@pytest.mark.parametrize('full_drain', [False, True])
@pytest.mark.parametrize('small_count', [24, 96])
def test_two_source_small_object_cohort_measurement(session, monkeypatch, full_drain, small_count):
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
            with lock: counts['completed'] += 1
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
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_args: SimpleNamespace(effective_cap=4, factor=1, reason='test'))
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
    print(f'SYNTHETIC_TWO_SOURCE objects={counts["completed"]} elapsed_s={elapsed:.3f} '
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
    assert 0 < counts['completed'] <= small_count + (1 if full_drain else 0)
