"""Compare actual lane decisions, not cloud performance, on a virtual link."""
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from app import express_priority, main, real_worker as worker, restore_slack
from test_express_priority import prepare
from test_restored_transfer_priority import queued, session


@pytest.mark.parametrize('mode', ['legacy', 'express', 'pressure', 'limited_slack'])
def test_mixed_lane_comparison(session, monkeypatch, mode):
    enabled = mode != 'legacy'
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', enabled)
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    archive, cold_wave, cold, cold_item = queued(session, 'cold', restored=True, expires=True)
    hot, hot_wave, standard, hot_item, run, config = prepare(session)
    if enabled:
        express_priority.freeze(session, hot_wave, run, config, hot)
    settings = main.runtime_settings(session)
    settings.task_lease_seconds = 3600
    session.add(main.RuntimeLaneControlState(id=1, approved_workers=1, effective_worker_cap=1))
    start = now = main.utcnow() + timedelta(seconds=1)
    deadline = start + timedelta(hours=10)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    tasks = {}
    for source, wave, obj, item in [(archive, cold_wave, cold, cold_item),
                                     (hot, hot_wave, standard, hot_item)]:
        wave.max_bytes = 51_000_000_000
        obj.size_bytes = item.size_bytes = 50_000_000_000
        item.available_at = start
        item.state = 'READY'
        item.predicted_transfer_seconds = 500
        if source == archive:
            obj.restore_expires_at = item.restore_expires_at = deadline
        small = main.ObjectRecord(source_id=source.id, wave_id=wave.id,
            object_key='approved/tiny', destination_object_key='approved/tiny',
            storage_class=obj.storage_class, size_bytes=65536, state='RESTORED',
            restored_at=start, restore_requested_at=obj.restore_requested_at,
            restore_expires_at=obj.restore_expires_at)
        session.add(small)
        session.flush()
        session.add(main.TransferQueueItem(source_id=source.id, project_id=source.migration_project_id,
            wave_id=wave.id, object_id=small.id, size_bytes=small.size_bytes, available_at=start,
            predicted_transfer_seconds=1, state='READY', priority_score=10,
            restore_expires_at=obj.restore_expires_at))
        tasks[source.id] = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
        session.add(tasks[source.id])
    session.commit()

    # Inject the publication boundary only. Recompute the real cumulative
    # budget every 10 seconds, including bytes still in flight on the lane.
    monkeypatch.setattr(worker, 'CONTINUOUS_SETTLEMENT_GRACE_SECONDS', 0)
    point = {}
    monkeypatch.setattr(express_priority, 'published', lambda *a, **kw: point)
    samples = []
    items = list(session.scalars(select(main.TransferQueueItem)))
    assert len(items) == 4
    def measure(at):
        rate = 10 if mode == 'pressure' and start <= at < start + timedelta(seconds=60) else 900
        samples.insert(0, SimpleNamespace(observed_at=at, aggregate_mbps=rate))
        remaining = sum(i.size_bytes for i in items if i.source_id == archive.id and i.state == 'READY')
        forecast = dict(waves=[dict(expires_at=deadline, remaining_bytes=remaining)] if remaining else [],
                        total_remaining_bytes=remaining, basis='MEASURED')
        occupied = sum(i.size_bytes for i in items if i.state == 'LEASED')
        pending = ()
        if mode == 'limited_slack' and at < start + timedelta(seconds=80):
            # Large already-requested volume tightens the deadline without
            # changing the physical link or making the restore urgent by
            # its individual copy time. Model its later release from the
            # forecast only after the ordinary work uses its slot.
            recoverable = int(810e6 * (deadline - start).total_seconds() / 8)
            archive_bytes = sum(i.size_bytes for i in items if i.source_id == archive.id)
            pending = [(deadline, recoverable - archive_bytes - int(810e6 * (restore_slack.MARGIN + 100) / 8))]
        budget = restore_slack.observe(forecast, samples[:3], at, pending=pending, occupied_bytes=occupied)
        budget = restore_slack.stabilize(budget, point.get('payload'))
        batches = {str(i.id): i.dispatch_batch_id for i in items if i.state == 'LEASED'}
        budget['occupancy'] = dict(batches=batches, leased_objects=len(batches))
        point.update(payload=budget, computed_at=at, version=len(samples),
                     generation='comparison', availability='AVAILABLE')
        return rate

    for age in (40, 30, 20, 10):
        measure(start - timedelta(seconds=age))
    order, waits, slacks = [], {}, []
    first_sizes = []
    active = None
    busy = 0.0
    completed = {}
    for _ in range(140):
        rate = measure(now)
        budget = point['payload']
        if budget['minimum_slack_seconds'] is not None:
            slacks.append(budget['minimum_slack_seconds'])
        if active is None:
            selected = main.select_global_transfer_lane_candidate(session, set(tasks), now)
            if not selected:
                now += timedelta(seconds=10)
                continue
            source = session.get(main.Source, selected.source_id)
            claims = worker.claim_continuous_transfer_batch(session, source, settings,
                tasks[source.id], max_items=1)
            assert len(claims) == 1
            active = claims[0]
            assert active.source_id == selected.source_id and active.lease_token
            assert active.id not in waits
            obj = session.get(main.ObjectRecord, active.object_id)
            order.append(obj.storage_class)
            first_sizes.append(active.size_bytes)
            waits[active.id] = (now-start).total_seconds()
            remaining_bytes = active.size_bytes
            session.commit()
        # Release the slot on completion, not at the next ten-second tick.
        seconds = 10
        if rate == 10:
            seconds = min(seconds, 60 - (now-start).total_seconds())
        chunk = min(remaining_bytes, round(rate * seconds * 1_000_000 / 8))
        duration = timedelta(seconds=chunk * 8 / (rate * 1_000_000))
        now += duration
        busy += duration.total_seconds()
        remaining_bytes -= chunk
        if remaining_bytes <= 0:
            # Simulated durable receipt. Exercise the worker's reconciliation
            # path immediately rather than model a crash grace period.
            completed[active.id] = (now-start).total_seconds()
            obj.state, obj.transferred_at = 'TRANSFERRED', now
            session.commit()
            assert worker.reconcile_completed_continuous_item_leases(session, source)
            session.commit()
            assert active.state == 'TRANSFERRED' and not active.lease_token
            active = None
            if len(waits) == len(items):
                break
    assert active is None and len(waits) == len(completed) == 4
    assert all(i.attempts == 1 for i in items)
    assert now < deadline and not session.scalar(select(main.RestoreAttempt.id))
    assert order[0] == ('STANDARD' if mode in ('express', 'limited_slack') else 'DEEP_ARCHIVE')
    if enabled and mode != 'limited_slack':
        assert order[:2] == [order[0]] * 2
    assert order.count('DEEP_ARCHIVE') == order.count('STANDARD') == 2
    assert (min(slacks) < 0) == (mode == 'pressure')
    elapsed = (now-start).total_seconds()
    assert busy == pytest.approx(elapsed)
    nominal = sum(i.size_bytes for i in items) * 8 / 900e6
    assert elapsed == pytest.approx(nominal + (60 * (1 - 10/900) if mode == 'pressure' else 0))
    if mode == 'express':
        assert max(completed[i.id] for i in items if i.source_id == hot.id) == pytest.approx(nominal/2)
    elif mode == 'limited_slack':
        assert order == ['STANDARD', 'DEEP_ARCHIVE', 'DEEP_ARCHIVE', 'STANDARD']
        assert first_sizes[0] == 65536 and first_sizes[-1] == 50_000_000_000
        assert 0 < min(slacks) <= 100
    elif mode == 'pressure':
        assert min(waits[i.id] for i in items if i.source_id == hot.id) >= 60
    for owner in (archive, hot):
        group = [i for i in items if i.source_id == owner.id]
        last = max(completed[i.id] for i in group)
        print(mode, owner.name, 'first_s', min(waits[i.id] for i in group),
              'max_wait_s', max(waits[i.id] for i in group), 'last_s', last,
              'Mbps_until_last', round(sum(i.size_bytes for i in group)*8/last/1e6, 2))
    print(mode, order, 'min_slack_s', min(slacks), 'occupancy', busy/elapsed, 'elapsed_s', elapsed)
