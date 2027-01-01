import json
from datetime import timedelta

import pytest
from sqlalchemy import select

from app import express_priority as priority, main
from test_restored_transfer_priority import queued, session
from express_test_window import set_slack


def snapshot(at):
    return dict(availability='AVAILABLE', generation='test', version=10, computed_at=at,
        payload=set_slack(dict(schema=3, mode='OBSERVE', reason='OBSERVED', observed_at=at,
            valid_until=at+timedelta(seconds=30), conservative_mbps=800,
            healthy_samples=2, occupancy=dict(batches={}, leased_objects=0)), 600))


def test_inflight_parts_pin_only_capacity_but_require_same_publication(monkeypatch):
    from sqlalchemy.dialects import postgresql
    from unittest.mock import Mock
    from app import console_read_models as rm, restore_slack

    db = Mock()
    point = snapshot(main.utcnow())
    monkeypatch.setattr(rm, 'read_snapshot', lambda *a, **kw: point)
    monkeypatch.setattr(restore_slack, 'matches_recent_samples', lambda *a: True)
    statements = []
    for parts in (False, True):
        assert priority.published(db, claim=True, inflight_parts=parts) is point
        statements.append(str(db.scalar.call_args.args[0].compile(dialect=postgresql.dialect())))
    assert statements[0].endswith(' FOR SHARE SKIP LOCKED')
    assert statements[1] == statements[0].replace('FOR SHARE SKIP LOCKED',
        f'FOR SHARE OF {rm.snapshots.name} SKIP LOCKED')
    db.scalar.return_value = None
    assert priority.published(db, claim=True, inflight_parts=True) is None


@pytest.mark.parametrize('locked,version,expected', [
    (True, 10, 'PUBLICATION_LOCK_BUSY'), (False, 11, 'PUBLICATION_CHANGED'),
    (False, 10, 'PUBLICATION_INVALIDATED')])
def test_refused_claim_diagnostics_never_authorize(locked, version, expected):
    from app.express_admission_trace import trace
    from unittest.mock import Mock
    db = Mock()
    point = snapshot(main.utcnow())
    db.scalar.return_value = 10 if locked else None
    db.execute.return_value.first.return_value = Mock(
        version=version, generation=point['generation'], computed_at=point['computed_at'])
    details = {}
    with trace(details):
        assert priority.publication_miss(db, point, locked=True) is None
    assert details['cause'] == expected
    if version == 11:
        assert details['current_version'] == 11


def test_capacity_trace_distinguishes_rejected_publications(monkeypatch):
    from app import console_read_models as rm, restore_slack
    from app.express_admission_trace import trace
    from unittest.mock import Mock
    session = Mock()
    point = snapshot(main.utcnow())
    monkeypatch.setattr(rm, 'read_snapshot', lambda *a, **kw: point)
    monkeypatch.setattr(restore_slack, 'matches_recent_samples', lambda *a: False)
    evidence = {}
    with trace(evidence):
        assert priority.published(session, claim=False) is None
    assert evidence['cause'] == 'SAMPLE_BASIS_CHANGED' and evidence['version'] == 10
    point['availability'] = 'PREPARING'
    point['reason_codes'] = ['SNAPSHOT_MISSING']
    second = {}
    with trace(second):
        assert priority.published(session, claim=False) is None
    assert second == dict(cause='SNAPSHOT_UNAVAILABLE', uncertainty='SNAPSHOT_MISSING')


def test_global_capacity_excludes_known_leases_and_charges_new_work(session):
    source, _, _, first = queued(session, 'first')
    _, _, _, second = queued(session, 'second', source=source)
    at = main.utcnow()
    session.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
    first.size_bytes = second.size_bytes = 50_000_000_000
    first.state = 'LEASED'
    first.lease_expires_at = at + timedelta(minutes=3)
    batch = main.TransferDispatchBatch(source_id=source.id, wave_id=first.wave_id)
    session.add(batch)
    session.flush()
    first.dispatch_batch_id = batch.id
    session.commit()
    report = snapshot(at)
    check = priority.shared_capacity
    assert check(session, report, second, at) == 'INSUFFICIENT_SLACK'
    report['payload']['occupancy'].update(batches={str(first.id): batch.id}, leased_objects=1)
    assert check(session, report, second, at) == 'WOULD_FIT'
    assert check(session, report, second, at + timedelta(seconds=30)) == 'STALE_BUDGET'
    report['payload']['occupancy']['batches'][str(first.id)] += 1
    assert check(session, report, second, at + timedelta(seconds=2)) == 'OCCUPANCY_UNCERTAIN'
    assert check(session, dict(report, availability='STALE'), second, at) == 'UNAVAILABLE'
    assert check(session, dict(report, computed_at='broken'), second, at) == 'UNKNOWN_BUDGET'
    report['payload']['windows'].append(dict(slack_seconds=1))
    assert check(session, report, second, at) == 'UNKNOWN_BUDGET'
    report['payload']['minimum_slack_seconds'] = None
    assert check(session, report, second, at) == 'UNKNOWN_BUDGET'


def test_concurrent_reservations_cannot_spend_same_slack(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locks')
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy.orm import sessionmaker
    source, _, _, first = queued(session, 'one')
    _, _, _, second = queued(session, 'two', source=source)
    session.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
    first.size_bytes = second.size_bytes = 50_000_000_000
    session.commit()
    at = main.utcnow()
    report = snapshot(at)
    gate = Barrier(2, timeout=10)
    factory = sessionmaker(bind=session.bind)
    def reserve(identity):
        with factory.begin() as local:
            item = local.get(main.TransferQueueItem, identity)
            gate.wait()
            reason = priority.shared_capacity(local, report, item, at, claim=True)
            if reason == 'WOULD_FIT':
                item.state = 'LEASED'
                item.lease_expires_at = at+timedelta(minutes=2)
            return reason
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(reserve, [first.id, second.id]))
    assert results.count('WOULD_FIT') == 1
    assert set(results) <= {'WOULD_FIT', 'CONTROLLER_UNAVAILABLE', 'INSUFFICIENT_SLACK'}


@pytest.mark.parametrize('pipeline, source, expected, origin', [
    (0, 1, 0, 'PIPELINE'), (20, 1, 20, 'PIPELINE'), (1, 20, 1, 'PIPELINE'),
    (None, 20, 20, 'SOURCE'), (None, 999, 999, 'DEFAULT'), (None, None, 999, 'DEFAULT')])
def test_precedence(pipeline, source, expected, origin):
    assert priority.resolve(pipeline, source) == priority.Decision(expected, origin)


@pytest.mark.parametrize('value', [False, True, '0', 0.0, -1, 21])
def test_invalid_pipeline_priority(value):
    with pytest.raises(ValueError):
        priority.resolve(value, 2)


def prepare(session, name='express'):
    source, wave, obj, item = queued(session, name)
    run = main.DynamicPipelineRun(source_id=source.id, selection_prefix='approved/',
                                  selection_storage_class='STANDARD', scheduled_restores=True)
    session.add(run)
    session.flush()
    params = dict(incremental=True, pipeline_priority=0, approved_prefix='approved/',
                  approved_bucket=source.s3_bucket, approved_destination=source.destination_bucket,
                  approved_route=source.destination_prefix)
    config = main.WaveCreationConfiguration(source_id=source.id, mode='dynamic',
        pipeline_run_id=run.id, parameters_json=json.dumps(params))
    session.add(config)
    session.flush()
    wave.pipeline_run_id = run.id
    wave.creation_configuration_id = config.id
    obj.object_key = 'approved/file'
    obj.destination_object_key = obj.object_key
    item.state = 'CANCELLED'
    session.flush()
    return source, wave, obj, item, run, config


def test_frozen_p0_survives_requeue_and_refresh_without_changing_urgency(session):
    source, wave, obj, item, run, config = prepare(session)
    priority.freeze(session, wave, run, config, source)
    config.revision += 1
    config.parameters_json = '{}'
    obj.multipart_upload_id = 'resume'
    obj.size_bytes = 50_000_000_000
    obj.transfer_progress_bytes = 10
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    session.commit()
    assert item.state == 'MULTIPART_RESUME'
    main.refresh_transfer_queue_priorities(session, source.id)
    session.commit()
    assert item.priority_band == 'NORMAL'
    assert json.loads(item.priority_details_json)['effective_priority'] == 0
    assert json.loads(item.priority_details_json)['priority_origin'] == 'PIPELINE'
    assert priority.for_wave(session, wave).revision == 1
    assert not main.enqueue_available_transfer_objects(session, wave)


def test_p0_cannot_leak_into_ordinary_selection_or_claim(session):
    from app import real_worker as worker
    source, wave, obj, item, run, config = prepare(session)
    priority.freeze(session, wave, run, config, source)
    main.enqueue_available_transfer_objects(session, wave)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    settings = main.runtime_settings(session)
    session.commit()
    for state in ['READY', 'RETRY_WAIT', 'MULTIPART_RESUME']:
        item.state = state
        item.priority_details_json = '{}'
        session.commit()
        assert main.select_global_transfer_lane_candidate(session, {source.id}) is None
        assert worker._continuous_ready_item_count(session, source.id, main.utcnow()) == 0
        assert worker._continuous_global_ready_item_count(session, main.utcnow()) == 0
        assert not worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
        assert item.state == state
    _, _, _, normal = queued(session, 'regular', source=source)
    selected = main.select_global_transfer_lane_candidate(session, {source.id})
    assert selected.id == normal.id
    claimed = worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1)
    assert [row.id for row in claimed] == [normal.id]


def pilot(session, monkeypatch, *, name='express', persisted=False):
    source, wave, obj, item, run, config = prepare(session, name)
    # A parked copy belongs to an active pipeline, not the PLANNED default.
    run.status = 'IN_PROGRESS'
    priority.freeze(session, wave, run, config, source)
    obj.size_bytes = 50_000_000_000
    obj.transfer_progress_bytes = 1024
    obj.multipart_upload_id = 'checkpoint'
    main.enqueue_available_transfer_objects(session, wave)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    if not session.get(main.RuntimeLaneControlState, 1):
        session.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
    settings = main.runtime_settings(session)
    session.commit()
    point = snapshot(main.utcnow())
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    if not persisted:
        monkeypatch.setattr(priority, 'published', lambda *args, **kwargs: point)
    return source, wave, obj, item, task, settings, point


def test_measured_capacity_veto_and_recovery_across_sessions(session, monkeypatch):
    """No injected forecast: persist independent samples, consolidate, then dispatch."""
    from sqlalchemy.orm import sessionmaker
    from app import console_read_models as rm, express_shadow, restore_slack, real_worker as worker
    from test_console_read_models import settle
    engine = session.bind
    with engine.begin() as c:
        rm.install(c)
    source, _, obj, item, task, settings, _ = pilot(session, monkeypatch, persisted=True)
    _, archive, pending, other = queued(session, 'protected')
    archive.status = pending.state = 'RESTORING'
    pending.storage_class = 'DEEP_ARCHIVE'
    pending.size_bytes = 10**12
    other.state = 'CANCELLED'
    at = main.utcnow() + timedelta(seconds=1)
    pending.restore_requested_at = at - timedelta(days=archive.restore_days) + timedelta(hours=6)
    for age in (40, 20, 0):
        session.add(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2))
    session.commit()
    factory = sessionmaker(bind=engine)
    rm.start_bootstrap(engine)
    previous_publication = None
    for index, (rate, expected, streak) in enumerate([
            (None, 'OBSERVED', 1), (900, 'OBSERVED', 2), (10, 'AT_RISK', 0),
            (900, 'AT_RISK', 0), (900, 'AT_RISK', 0), (900, 'OBSERVED', 1),
            (900, 'OBSERVED', 2)]):
        now = at + timedelta(seconds=20*index)
        for module, name in ((rm, 'now'), (main, 'utcnow'), (worker, 'utcnow')):
            monkeypatch.setattr(module, name, lambda: now)
        if rate:
            with factory.begin() as writer:
                writer.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=rate, active_workers=2))
            if index == 2:
                with factory() as dispatcher:
                    assert not priority.published(dispatcher, claim=True)
                    assert not priority.candidate(dispatcher, {source.id}, now)
        settle(engine, max_turns=200)
        observation = express_shadow.sample(engine, explain=True)
        assert observation['state'] == ('AT_RISK' if expected == 'AT_RISK'
                                        else 'STABLE' if streak == 2 else 'RECOVERING')
        if expected == 'AT_RISK':
            window = observation['critical_window']
            assert window['slack_seconds'] <= 0
            assert window['window_pending_restore_bytes'] == 10**12
            assert window['cumulative_bytes'] >= window['window_pending_restore_bytes']
            breakdown = window['wave_breakdown']
            assert breakdown['waves'][0] == {
                'wave_id': archive.id, 'restored_bytes': 0, 'pending_bytes': 10**12,
            }
        else:
            assert 'critical_window' not in observation
        with factory() as dispatcher:
            point = priority.published(dispatcher, claim=False)
            assert point and point['payload']['pending_restore_bytes'] == 10**12
            if previous_publication is not None:
                assert dispatcher.scalar(previous_publication) is None
            previous_publication = priority.publication_query(
                point['generation'], point['version'], point['computed_at'])
            assert dispatcher.scalar(previous_publication) == point['version']
            budget = point['payload']
            assert (budget['reason'], budget['healthy_samples']) == (expected, streak), (index, budget)
            assert bool(priority.candidate(dispatcher, {source.id}, now)) == (streak == 2)
            if index == 1:
                # A correction to an older input does not advance the latest timestamp.
                older = dispatcher.get(main.RuntimeLaneMeasurement, budget['sample_basis'][1][0])
                older.aggregate_mbps = 10
                dispatcher.flush()
                assert not priority.published(dispatcher, claim=True)
                dispatcher.rollback()
            if index != 1:
                claimed = worker.claim_continuous_transfer_batch(dispatcher, dispatcher.get(main.Source, source.id),
                    main.runtime_settings(dispatcher), dispatcher.get(main.Task, task.id))
                assert [row.id for row in claimed] == ([item.id] if streak == 2 else [])
                dispatcher.commit()
        session.expire_all()
        assert obj.multipart_upload_id == 'checkpoint'
        assert item.state == ('LEASED' if index == 6 else 'MULTIPART_RESUME')
        assert pending.state == 'RESTORING'


def test_republished_corrected_measurements_stay_in_recovery():
    from app import restore_slack
    at = main.utcnow()
    point = snapshot(at)
    budget = point['payload']
    budget['sample_at'] = at
    budget['sample_basis'] = [[3, at.isoformat(), 900], [2, 'prior', 900], [1, 'older', 900]]
    changed = dict(budget, conservative_mbps=720,
                   sample_basis=[[3, at.isoformat(), 900], [2, 'prior', 800], [1, 'older', 900]])
    republished = restore_slack.stabilize(changed, budget)
    assert restore_slack.simulate(republished, 50_000_000_000, at) == 'RECOVERING'


@pytest.mark.parametrize('mismatch', ['publication', 'rate', 'window'])
def test_unpaired_history_cannot_rearm_a_parked_lease(session, monkeypatch, mismatch):
    from sqlalchemy.orm import sessionmaker
    from app import console_read_models as rm, express_shadow, real_worker as worker, restore_slack
    from test_console_read_models import settle

    engine = session.bind
    now = main.utcnow()
    for module, name in ((main, 'utcnow'), (rm, 'now'), (worker, 'utcnow')):
        monkeypatch.setattr(module, name, lambda: now)
    with engine.begin() as connection:
        rm.install(connection)
    source, _, _, item, task, _, _ = pilot(session, monkeypatch, persisted=True)
    source_id, task_id, item_id = source.id, task.id, item.id
    session.rollback()
    factory = sessionmaker(bind=engine)
    with factory.begin() as writer:
        writer.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
    rm.start_bootstrap(engine)
    settle(engine, max_turns=200)
    assert express_shadow.sample(engine)['state'] == 'RECOVERING'
    # A fresh timestamp and unchanged samples alone cannot prove the rate or slack.
    if mismatch != 'publication':
        now += timedelta(seconds=10)
        with factory.begin() as writer:
            writer.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        settle(engine, max_turns=200)
        assert express_shadow.sample(engine)['state'] == 'STABLE'
    snapshots = rm.snapshots
    with engine.begin() as conn:
        target = (snapshots.c.scope_type == restore_slack.SCOPE) & (snapshots.c.scope_id == 0)
        if mismatch != 'publication':
            budget = json.loads(conn.scalar(select(snapshots.c.payload_json).where(target)))
            assert budget['conservative_mbps'] <= 810 and budget['healthy_samples'] == 2
            if mismatch == 'rate':
                budget['conservative_mbps'] = 900
            else:
                # The minimum agrees with the row but the deadline cannot cover 1 TB.
                budget.update(minimum_slack_seconds=600, pending_restore_bytes=10**12, restored_bytes=0,
                    windows=[dict(expires_at=(now + timedelta(hours=2)).isoformat(),
                                  remaining_bytes=10**12, pending_restore_bytes=10**12,
                                  cumulative_bytes=10**12, slack_seconds=600)])
            control = rm.state(conn)
            rm._store(conn, control, restore_slack.SCOPE, 0, control['version'], budget, computed_at=now)
        else:
            result = conn.execute(snapshots.update().where(target).values(computed_at=now - timedelta(seconds=1)))
            assert result.rowcount == 1
    with factory.begin() as dispatcher:
        assert not worker.claim_continuous_transfer_batch(dispatcher, dispatcher.get(main.Source, source_id),
            main.runtime_settings(dispatcher), dispatcher.get(main.Task, task_id))
    assert express_shadow.sample(engine)['state'] == 'INVALID_POINT'

    for step in (1, 2):
        now += timedelta(seconds=10)
        with factory.begin() as writer:
            writer.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        settle(engine, max_turns=200)
        observed = express_shadow.sample(engine, explain=True, candidate_bytes=50_000_000_000)
        assert observed['state'] == ('RECOVERING' if step == 1 else 'STABLE')
        with factory.begin() as dispatcher:
            claimed = worker.claim_continuous_transfer_batch(dispatcher, dispatcher.get(main.Source, source_id),
                main.runtime_settings(dispatcher), dispatcher.get(main.Task, task_id))
            assert [row.id for row in claimed] == ([] if step == 1 else [item_id])
        with factory() as reader:
            queued_item = reader.get(main.TransferQueueItem, item_id)
            assert queued_item.attempts == step - 1
            assert queued_item.state == ('MULTIPART_RESUME' if step == 1 else 'LEASED')
            assert reader.get(main.ObjectRecord, queued_item.object_id).multipart_upload_id == 'checkpoint'


@pytest.mark.parametrize('failed_publication', [False, True])
def test_sample_revision_vetoes_actual_claim_until_measurement_advances(session, monkeypatch, failed_publication):
    from sqlalchemy.orm import sessionmaker
    from app import console_read_models as rm, express_shadow, real_worker as worker, restore_slack
    from test_console_read_models import settle

    engine = session.bind
    now = main.utcnow()
    for module, name in ((main, 'utcnow'), (rm, 'now'), (worker, 'utcnow')):
        monkeypatch.setattr(module, name, lambda: now)
    with engine.begin() as connection:
        rm.install(connection)
    source, _, _, item, task, _, _ = pilot(session, monkeypatch, persisted=True)
    source_id, task_id, item_id = source.id, task.id, item.id
    session.rollback()
    factory = sessionmaker(bind=engine)
    with factory.begin() as writer:
        writer.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
    rm.start_bootstrap(engine)
    settle(engine, max_turns=200)
    assert express_shadow.sample(engine)['state'] == 'RECOVERING'

    def advance():
        nonlocal now
        now += timedelta(seconds=10)
        with factory.begin() as writer:
            writer.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        settle(engine, max_turns=200)

    advance()
    assert express_shadow.sample(engine)['state'] == 'STABLE'
    if failed_publication:
        now += timedelta(seconds=1)

        def fail_prepare(*args):
            raise ValueError('no estimate')

        with monkeypatch.context() as patch:
            patch.setattr(restore_slack, 'prepare', fail_prepare)
            with factory.begin() as writer:
                latest = writer.scalars(select(main.RuntimeLaneMeasurement)
                    .order_by(main.RuntimeLaneMeasurement.observed_at.desc()).limit(1)).one()
                latest.aggregate_mbps = 850
            settle(engine, max_turns=200)
        assert express_shadow.sample(engine)['state'] == 'NO_CURRENT_POINT'
    with factory.begin() as writer:
        older = writer.scalars(select(main.RuntimeLaneMeasurement)
            .order_by(main.RuntimeLaneMeasurement.observed_at.desc()).offset(1).limit(1)).one()
        older.aggregate_mbps = 800
    assert express_shadow.sample(engine)['state'] == ('NO_CURRENT_POINT' if failed_publication else 'NEW_INPUT')
    now += timedelta(seconds=1)
    settle(engine, max_turns=200)
    assert express_shadow.sample(engine)['state'] == 'RECOVERING'

    def claim():
        with factory.begin() as dispatcher:
            result = worker.claim_continuous_transfer_batch(
                dispatcher, dispatcher.get(main.Source, source_id),
                main.runtime_settings(dispatcher), dispatcher.get(main.Task, task_id))
            return [row.id for row in result]

    if failed_publication:
        assert claim() == []
        advance()
        assert express_shadow.sample(engine)['state'] == 'RECOVERING'
    assert claim() == []
    with factory() as reader:
        queued_item = reader.get(main.TransferQueueItem, item_id)
        assert queued_item.attempts == 0 and queued_item.state == 'MULTIPART_RESUME'
        assert reader.get(main.ObjectRecord, queued_item.object_id).multipart_upload_id == 'checkpoint'
    advance()
    assert express_shadow.sample(engine)['state'] == 'STABLE'
    assert claim() == [item_id]
    with factory() as reader:
        queued_item = reader.get(main.TransferQueueItem, item_id)
        assert queued_item.attempts == 1 and queued_item.state == 'LEASED'
        assert reader.get(main.ObjectRecord, queued_item.object_id).multipart_upload_id == 'checkpoint'


def test_postgres_real_claim_publication_and_shared_budget(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locks')
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy.orm import sessionmaker
    from app import console_read_models as rm, real_worker as worker, restore_slack
    from test_console_read_models import settle

    engine = session.bind
    with engine.begin() as connection:
        rm.install(connection)
    jobs = [pilot(session, monkeypatch, name=name, persisted=True) for name in ('first', 'second')]
    _, archive, _, _ = queued(session, 'next-restore')
    archive.status = 'RESTORE_SCHEDULED'
    session.commit()
    rm.start_bootstrap(engine)
    settle(engine, max_turns=200)
    # Bootstrap may take longer than a physical sample's lifetime. This
    # rehearsal tests competition on a fresh budget, not bootstrap speed.
    at = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    monkeypatch.setattr(worker, 'utcnow', lambda: at)
    session.add_all(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
        aggregate_mbps=900, active_workers=2) for age in (0, 20, 40))
    session.commit()
    with engine.connect() as connection:
        basis = restore_slack.sample_basis(restore_slack.recent_samples(connection))

    def publish(seconds):
        budget = snapshot(at)['payload']
        budget.update(sample_basis=basis, sample_at=at)
        set_slack(budget, seconds)
        with engine.begin() as connection:
            control = rm.state(connection)
            rm._store(connection, control, restore_slack.SCOPE, 0, control['version'], budget, computed_at=at)

    publish(600)
    source, _, obj, item, task, settings, _ = jobs[0]
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == item.id
    session.commit()
    publish(10)
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    session.commit()
    assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'checkpoint'
    publish(600)
    gate = Barrier(2, timeout=10)
    factory = sessionmaker(bind=engine)

    # Hold one transaction open on each side in turn. Neither claimant may
    # wait for the other or spend capacity not yet visible in its snapshot.
    from app import express_admission
    with factory() as scheduler, factory() as dispatcher:
        report = snapshot(at)['payload']
        report.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, sample_basis=basis, sample_at=at)
        report['occupancy']['additional_bytes'] = 0
        with engine.begin() as connection:
            control = rm.state(connection)
            rm._store(connection, control, restore_slack.SCOPE, 0, control['version'], report, computed_at=at)
        def admit():
            return express_admission.preflight(scheduler, archive, 5*10**12, True)
        def claim():
            return worker.claim_continuous_transfer_batch(dispatcher, dispatcher.get(main.Source, source.id),
                main.runtime_settings(dispatcher), dispatcher.get(main.Task, task.id))
        assert admit().allow
        assert not claim()
        dispatcher.rollback()
        scheduler.rollback()
        assert len(claim()) == 1
        assert admit().reason == 'CONTROLLER_UNAVAILABLE'
        scheduler.rollback()
        dispatcher.rollback()
    publish(600)

    # A dispatcher can lose its transaction after obtaining a lease but
    # before publishing it. The reservation and its accounting must be
    # atomic: the next committed claim still has the full budget.
    from app import express_decisions
    with factory() as interrupted:
        owner = interrupted.get(main.Source, source.id)
        anchor = interrupted.get(main.Task, task.id)
        claims = worker.claim_continuous_transfer_batch(
            interrupted, owner, main.runtime_settings(interrupted), anchor)
        assert [row.id for row in claims] == [item.id]
        assert claims[0].dispatch_batch_id is not None
        interrupted.rollback()
    with factory() as observer:
        resumed = observer.get(main.TransferQueueItem, item.id)
        assert resumed.state == 'MULTIPART_RESUME' and resumed.attempts == 0
        assert resumed.lease_token is None and resumed.dispatch_batch_id is None
        assert observer.scalar(select(main.TransferDispatchBatch.id)) is None
        decision = express_decisions.latest(observer.connection(), [resumed.wave_id]).get(resumed.wave_id)
        assert decision is None or decision['reason'] != 'RESERVED'

    def reserve(job):
        with factory.begin() as local:
            owner = local.get(main.Source, job[0].id)
            task = local.get(main.Task, job[4].id)
            settings = main.runtime_settings(local)
            gate.wait()
            return len(worker.claim_continuous_transfer_batch(local, owner, settings, task))

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(reserve, jobs)) == [0, 1]
    session.expire_all()
    assert sorted(job[3].state for job in jobs) == ['LEASED', 'MULTIPART_RESUME']
    assert all(job[2].multipart_upload_id == 'checkpoint' for job in jobs)
    winner, = (job[3] for job in jobs if job[3].state == 'LEASED')
    loser, = (job[3] for job in jobs if job[3].state == 'MULTIPART_RESUME')
    batch, = session.scalars(select(main.TransferDispatchBatch)).all()
    assert winner.attempts == 1 and winner.lease_token and winner.dispatch_batch_id == batch.id
    assert loser.attempts == 0 and loser.lease_token is None and loser.dispatch_batch_id is None
    decisions = express_decisions.latest(session.connection(), [winner.wave_id, loser.wave_id])
    assert decisions[winner.wave_id]['reason'] == 'RESERVED'
    assert loser.wave_id not in decisions or decisions[loser.wave_id]['reason'] != 'RESERVED'


def test_idle_hold_preserves_sampling_reason_without_granting_capacity(session, monkeypatch):
    from app import express_decisions as audit, real_worker as worker
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    task.state = 'READY'
    session.commit()
    budget = point['payload']
    for reason in ('MISSING_SAMPLES', 'NO_MEASURED_CAPACITY', 'STALE_SAMPLES'):
        budget.update(reason=reason, healthy_samples=0, conservative_mbps=None)
        if reason == 'STALE_SAMPLES':
            budget['valid_until'] = budget['observed_at'] - timedelta(seconds=50)
        assert not worker.claim_task(session, 300, frozenset({'TRANSFER_CONTINUOUS'}))
        session.rollback()
        assert audit.latest(session.connection(), [wave.id])[wave.id]['reason'] == reason
        assert not task.attempts and not item.lease_token
        assert obj.multipart_upload_id == 'checkpoint'
    point.update(snapshot(main.utcnow()))
    assert worker.claim_task(session, 300, frozenset({'TRANSFER_CONTINUOUS'})).id == task.id
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]


def test_idle_hold_is_durable_without_claiming_or_committing_unrelated_changes(session, monkeypatch):
    from app import express_decisions as audit, real_worker as worker
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    task.state = 'READY'
    session.commit()
    set_slack(point['payload'], 1)
    assert not main.select_global_transfer_lane_candidate(session, {source.id}, record_decision=False)
    assert not audit.latest(session.connection(), [wave.id])
    original = wave.name
    wave.name = 'not committed'
    for _ in range(2):
        assert not worker.claim_task(session, 300, frozenset({'TRANSFER_CONTINUOUS'}))
        session.rollback()
    assert wave.name == original and task.state == 'READY' and not task.attempts
    assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'checkpoint'
    held, = session.execute(select(audit.history)).all()
    assert held.reason == 'INSUFFICIENT_SLACK' and held.queue_item_id == item.id
    set_slack(point['payload'], 600)
    assert worker.claim_task(session, 300, frozenset({'TRANSFER_CONTINUOUS'})).id == task.id
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    session.rollback()
    assert audit.latest(session.connection(), [wave.id])[wave.id]['reason'] == 'INSUFFICIENT_SLACK'
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    session.commit()
    assert audit.latest(session.connection(), [wave.id])[wave.id]['reason'] == 'RESERVED'


def test_queue_risk_veto_matches_transfer_priority_at_each_cost_boundary(session):
    _, _, obj, item = queued(session, 'cost-boundary', restored=True)
    now = main.utcnow()
    settings = main.runtime_settings(session)
    obj.restore_expires_at = None
    for buffer in (0, 10800):
        settings.continuous_transfer_min_buffer_seconds = buffer
        for predicted in (.5, 1, 299, 300, 302.5, 36000):
            item.predicted_transfer_seconds = predicted
            charge = max(1, predicted) + max(60, .2 * predicted)
            for delta in (-.01, 0, .01):
                deadline = now + timedelta(hours=6, seconds=buffer + charge + delta)
                item.restore_expires_at = deadline
                session.flush()
                _, band, _, _ = main.transfer_priority(deadline, predicted, settings, now,
                    wave_available_ratio=1, age_seconds=43200, source_business_priority=1)
                assert priority.risk_pending(session, settings, now) == (band in ('URGENT', 'CRITICAL')), (
                    buffer, predicted, delta, band)


def test_risk_pairs_each_deadline_with_its_own_transfer(session, monkeypatch):
    source, _, _, item, _, settings, _ = pilot(session, monkeypatch)
    _, _, _, soon = queued(session, 'soon', restored=True, expires=True)
    _, _, _, large = queued(session, 'large', restored=True, expires=True)
    now = main.utcnow()
    settings.continuous_transfer_min_buffer_seconds = 3600
    soon.restore_expires_at = now + timedelta(hours=9)
    soon.predicted_transfer_seconds = 10
    large.restore_expires_at = now + timedelta(hours=48)
    large.predicted_transfer_seconds = 10 * 3600
    session.commit()
    assert priority.candidate(session, {source.id}, now) == item
    # Exactly 6h viable slack after the transfer, 20% retry and 1h reserve.
    large.restore_expires_at = now + timedelta(hours=19)
    session.commit()
    assert priority.risk_pending(session, settings, now)
    assert priority.candidate(session, {source.id}, now) is None
    large.restore_expires_at += timedelta(seconds=1)
    session.commit()
    assert not priority.risk_pending(session, settings, now)
    soon.predicted_transfer_seconds = 0
    session.commit()
    assert priority.risk_pending(session, settings, now)


@pytest.mark.parametrize('new_limit', [100, 2000, 0])
def test_live_bandwidth_change_holds_express_and_restore_admission(session, monkeypatch, new_limit):
    from app import express_admission, express_decisions, real_worker as worker

    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'new-archive')
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, bandwidth_limit_mbps=settings.max_throughput_mbps)
    budget['occupancy']['additional_bytes'] = 0
    assert priority.candidate(session, {source.id}, main.utcnow()) == item

    # Keep the ORM settings cached at the old value, as in a live worker.
    runtime = main.RuntimeSettings.__table__
    session.execute(runtime.update().where(runtime.c.id == 1).values(max_throughput_mbps=new_limit))
    assert settings.max_throughput_mbps != new_limit
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert express_decisions.latest(session.connection(), [wave.id])[wave.id]['reason'] == 'BANDWIDTH_LIMIT_CHANGED'
    assert express_admission.preflight(session, archive, 5*10**9, True).reason == 'BANDWIDTH_LIMIT_CHANGED'
    assert item.attempts == 0 and not item.lease_token and obj.multipart_upload_id == 'checkpoint'

    budget.update(bandwidth_limit_mbps=new_limit, conservative_mbps=90 if new_limit == 100 else 800)
    assert express_admission.preflight(session, archive, 5*10**9, True).allow
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    assert obj.multipart_upload_id == 'checkpoint'


def test_buffer_increase_during_risk_read_defers_until_rechecked(session, monkeypatch):
    from app import express_admission, real_worker as worker

    source, _, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'buffer-race')
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    original = priority.risk_pending
    table = main.RuntimeSettings.__table__

    def raise_buffer(db, current, now):
        assert not original(db, current, now)
        db.execute(table.update().where(table.c.id == 1).values(
            continuous_transfer_min_buffer_seconds=current.continuous_transfer_min_buffer_seconds + 60))
        return False

    with monkeypatch.context() as racing:
        racing.setattr(priority, 'risk_pending', raise_buffer)
        assert not priority.candidate(session, {source.id}, main.utcnow())
        assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
        assert express_admission.preflight(session, archive, 5*10**12, True).reason == 'RESTORE_RISK'
        assert not item.lease_token and not item.attempts and obj.multipart_upload_id == 'checkpoint'
    assert express_admission.preflight(session, archive, 5*10**12, True).allow
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]


def test_claim_rechecks_protected_restore_after_entering_lane_barrier(session, monkeypatch):
    from app import express_decisions, real_worker as worker
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, _, _, restored = queued(session, 'newly-urgent', restored=True, expires=True)
    restored.restore_expires_at = main.utcnow() + timedelta(hours=48)
    restored.predicted_transfer_seconds = 5
    session.commit()
    assert priority.candidate(session, {source.id}, main.utcnow()) == item

    def before_barrier(_session, *, claim):
        assert claim
        restored.restore_expires_at = main.utcnow() + timedelta(minutes=5)
        _session.flush()
        return point

    monkeypatch.setattr(priority, 'published', before_barrier)
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert item.state == 'MULTIPART_RESUME' and item.attempts == 0 and item.lease_token is None
    assert obj.multipart_upload_id == 'checkpoint'
    assert express_decisions.latest(session.connection(), [wave.id])[wave.id]['reason'] == 'RESTORE_RISK'


@pytest.mark.parametrize('queue_snapshot', ['absent', 'current', 'stale-deadline', 'buffer-change', 'urgent-lease'])
def test_postgres_claim_sees_restore_committed_by_polling_before_lane_check(session, monkeypatch, queue_snapshot):
    from sqlalchemy.orm import Session
    from app import express_decisions, real_worker as worker

    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires independent PostgreSQL transactions and row locks')
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, _, restored, pending = queued(session, 'other-source', restored=True, expires=True)
    restored.restore_expires_at = pending.restore_expires_at = main.utcnow() + timedelta(hours=48)
    if queue_snapshot == 'buffer-change':
        restored.restore_expires_at = pending.restore_expires_at = main.utcnow() + timedelta(hours=10)
    pending.predicted_transfer_seconds = 10
    if queue_snapshot == 'absent':
        restored.planned_transfer_seconds = pending.predicted_transfer_seconds
        session.delete(pending)
    session.commit()
    assert priority.candidate(session, {source.id}, main.utcnow()) == item
    def publish_before_barrier(_session, *, claim):
        assert claim
        with Session(session.bind) as poller, poller.begin():
            if queue_snapshot == 'buffer-change':
                poller.get(main.RuntimeSettings, 1).continuous_transfer_min_buffer_seconds = 5 * 3600
                return point
            deadline = main.utcnow() + timedelta(minutes=5)
            poller.get(main.ObjectRecord, restored.id).restore_expires_at = deadline
            if queue_snapshot == 'current':
                poller.get(main.TransferQueueItem, pending.id).restore_expires_at = deadline
            elif queue_snapshot == 'urgent-lease':
                # The old queue deadline is still safe, but another Raiju
                # already claimed the newly urgent object in this interval.
                peer = poller.get(main.TransferQueueItem, pending.id)
                peer.state, peer.lease_token, peer.lease_expires_at = 'LEASED', 'peer', deadline
                poller.get(main.ObjectRecord, restored.id).state = 'TRANSFERRING'
        return point

    original_risk = priority.risk_pending
    def check_while_locked(claimant, configuration, now):
        lane = main.RuntimeLaneControlState
        with Session(session.bind) as competitor:
            assert competitor.scalar(select(lane.id).where(lane.id == 1)
                                     .with_for_update(skip_locked=True)) is None
        return original_risk(claimant, configuration, now)

    monkeypatch.setattr(priority, 'published', publish_before_barrier)
    monkeypatch.setattr(priority, 'risk_pending', check_while_locked)
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert item.state == 'MULTIPART_RESUME' and item.attempts == 0 and item.lease_token is None
    assert obj.multipart_upload_id == 'checkpoint'
    assert express_decisions.latest(session.connection(), [wave.id])[wave.id]['reason'] == 'RESTORE_RISK'


@pytest.mark.parametrize('decision', ['claim', 'restore'])
def test_postgres_refill_cannot_hide_urgent_restore_during_risk_read(session, monkeypatch, decision):
    from sqlalchemy import event
    from sqlalchemy.orm import Session
    from app import express_admission, real_worker as worker

    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires two independent Read Committed connections')
    source, _, checkpoint, item, task, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'next-archive')
    _, wave, restored, peer = queued(session, 'refill', restored=True)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    restored.restore_expires_at = now + timedelta(hours=1)
    restored.planned_transfer_seconds = 300
    session.delete(peer)
    session.commit()
    assert priority.risk_pending(session, settings, now)
    wave_id = wave.id
    refills = []

    def refill(_conn, _cursor, sql, *_args):
        if not refills and 'FROM transfer_queue_items LEFT OUTER JOIN LATERAL' in sql:
            # This restore is urgent both before and after the handoff.
            with Session(session.bind) as other, other.begin():
                refills.append(main.enqueue_available_transfer_objects(other, other.get(main.Wave, wave_id), now))

    connection = session.connection()
    event.listen(connection, 'after_cursor_execute', refill)
    try:
        if decision == 'claim':
            claimed = worker.claim_continuous_transfer_batch(session, source, settings, task)
        else:
            verdict = express_admission.preflight(session, candidate, 10**12, True)
    finally:
        event.remove(connection, 'after_cursor_execute', refill)
    assert refills == [1]
    if decision == 'claim':
        assert not claimed
    else:
        assert verdict.reason == 'RESTORE_RISK'
    assert priority.risk_pending(session, settings, now)
    assert not item.lease_token and not item.attempts and checkpoint.multipart_upload_id == 'checkpoint'
    assert not session.scalar(select(main.RestoreAttempt.id))


@pytest.mark.parametrize('attached', [False, True])
def test_real_claim_revalidates_cross_source_risk_and_multipart(session, monkeypatch, attached):
    from app import real_worker as worker
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    other, _, restored_object, restored = queued(session, 'restored', restored=True, expires=True)
    restored.predicted_transfer_seconds = 10
    session.commit()
    ids = {source.id, other.id}
    assert main.select_global_transfer_lane_candidate(session, ids).id == item.id
    assert main.select_global_transfer_lane_candidate(session, ids, restored_only=True).id == restored.id
    restored.predicted_transfer_seconds = 4*86400
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, ids).id == restored.id
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert item.state == 'MULTIPART_RESUME'
    restored.predicted_transfer_seconds = 10
    session.commit()
    if not attached:
        restored.state = 'CANCELLED'
        restored_object.restore_expires_at = main.utcnow() + timedelta(minutes=5)
        session.commit()
        assert main.select_global_transfer_lane_candidate(session, ids) is None
        assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
        assert item.state == 'MULTIPART_RESUME' and item.attempts == 0 and item.lease_token is None
        assert obj.multipart_upload_id == 'checkpoint'
        # Leaving the protection horizon is enough to retry using the
        # existing healthy publication; the object stays outside the queue.
        restored_object.planned_transfer_seconds = restored.predicted_transfer_seconds
        restored_object.restore_expires_at = main.utcnow() + timedelta(hours=12)
        session.commit()
    else:
        # An overdue active row remains protected until the ordinary
        # lifecycle has explicitly flagged reapproval. The Express path
        # must neither clear the row itself nor request a new restore.
        restored.restore_expires_at = main.utcnow() - timedelta(seconds=1)
        session.commit()
        assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
        assert restored.state == 'READY' and item.attempts == 0
        restored_object.multipart_upload_id = 'ordinary-checkpoint'
        assert main.refresh_transfer_queue_priorities(session, other.id, now=main.utcnow())
        session.commit()
        protected_wave = session.get(main.Wave, restored.wave_id)
        assert protected_wave.restore_reapproval_required
        assert restored.state == 'REAPPROVAL_REQUIRED'
        assert restored_object.state == 'RESTORE_REQUESTED'
        assert restored_object.multipart_upload_id == 'ordinary-checkpoint'
        assert not priority.risk_pending(session, settings, main.utcnow())
        assert session.scalar(select(main.RestoreAttempt.id)) is None
    point['availability'] = 'STALE'
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    point['availability'] = 'AVAILABLE'
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    session.commit()
    assert item.state == 'LEASED' and item.lease_token
    assert obj.state == 'TRANSFERRING' and obj.multipart_upload_id == 'checkpoint'
    assert obj.transfer_progress_bytes == 1024
    batch = session.get(main.TransferDispatchBatch, item.dispatch_batch_id)
    assert batch.object_count == 1 and 'Express P0' in batch.reason


@pytest.mark.parametrize("barrier", ["maintenance", "global_drain", "project_drain", "source_drain"])
def test_real_claim_respects_operator_barriers_and_keeps_multipart(session, monkeypatch, barrier):
    from app import maintenance, real_worker as worker

    source, _, obj, item, task, settings, _ = pilot(session, monkeypatch)
    if barrier == "maintenance":
        run = maintenance.enter(session.bind, actor="test", reason="Express admission regression")
        assert run["active"]
    else:
        owner = {"global_drain": settings, "project_drain": source.migration_project,
                 "source_drain": source}[barrier]
        owner.continuous_transfer_drain_requested = True
        session.commit()

    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == []
    session.rollback()
    assert item.state == "MULTIPART_RESUME" and not item.lease_token
    assert item.attempts == 0
    assert obj.multipart_upload_id == "checkpoint" and obj.transfer_progress_bytes == 1024
    assert session.scalar(select(main.TransferDispatchBatch.id)) is None

    if barrier == "maintenance":
        # Simulate the running task acknowledging its checkpoint and all
        # workers reporting HELD through the actual maintenance barrier.
        task.state = "READY"
        session.commit()
        assert maintenance.admit(session.bind, "all", worker=True) is None
        assert not maintenance.resume(session.bind, execution_id=run["execution_id"])["active"]
        task.state = "RUNNING"
        session.commit()
    else:
        owner.continuous_transfer_drain_requested = False
        session.commit()

    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    session.commit()
    assert item.state == "LEASED" and item.lease_token and item.attempts == 1
    assert obj.multipart_upload_id == "checkpoint" and obj.transfer_progress_bytes == 1024


def test_express_competes_before_ordinary_quantum_but_never_before_risk(session, monkeypatch):
    from app import real_worker as worker
    source, _, _, _, task, _, _ = pilot(session, monkeypatch)
    other, _, _, restored = queued(session, 'other', restored=True, expires=True)
    task.state = 'READY'
    restored.predicted_transfer_seconds = 10
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, other.id, 2, 2, elapsed_seconds=0)
    restored.predicted_transfer_seconds = 4*86400
    session.commit()
    assert not worker.global_lane_should_yield_after_fill(session, other.id, 2, 2, elapsed_seconds=0)


@pytest.mark.parametrize('after_poll', ['RESTORING', 'TRANSFER_DRAINING', 'RESTORE_REQUEST_FAILED'])
def test_p0_waits_for_restore_capture_without_restarting_multipart(session, monkeypatch, after_poll):
    from app import real_worker as worker
    source, _, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, wave, _, _ = queued(session, 'archive')
    wave.status = 'RESTORE_SCHEDULED'
    pending = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='READY')
    session.add(pending)
    session.commit()
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    pending.state, wave.status = 'SUCCEEDED', after_poll
    wave.batch_job_id = 'issued-before-capture'
    session.commit()
    from app import express_admission
    evidence = {}
    assert express_admission.awaiting_capture(session, {}, evidence=evidence)
    assert evidence == dict(task_id=pending.id, wave_id=wave.id, source_id=wave.source_id,
                            task_state='SUCCEEDED', reason='AWAITING_PUBLICATION')
    assert not worker.claim_continuous_transfer_batch(session, source, settings, task)
    point['payload']['observed_submissions'] = [pending.id]
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    assert obj.multipart_upload_id == 'checkpoint' and obj.transfer_progress_bytes == 1024


def test_legacy_standard_submission_does_not_require_restore_capture(session):
    from app import express_admission

    _, wave, _, _ = queued(session, 'legacy-standard')
    wave.status = 'RESTORED'
    session.add(main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='SUCCEEDED'))
    session.commit()
    assert wave.batch_job_id is None
    assert not express_admission.awaiting_capture(session, {})


@pytest.mark.parametrize('prior_task_state,wave_status,kind,covered,expected', [
    ('READY', 'READY_FOR_RESTORE', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('RUNNING', 'READY_FOR_RESTORE', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'RESTORING', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'RESTORING', 'SUBMIT_BATCH_RESTORE', True, 'WITHIN_CAPACITY'),
    ('SUCCEEDED', 'RESTORED', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'TRANSFERRING', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'TRANSFER_DRAINING', 'SUBMIT_BATCH_RESTORE', True, 'WITHIN_CAPACITY'),
    ('SUCCEEDED', 'PAUSED', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'FAILED', 'SUBMIT_BATCH_RESTORE', False, 'RESTORE_CAPTURE_PENDING'),
    ('SUCCEEDED', 'RESTORE_REAPPROVAL_REQUIRED', 'SUBMIT_BATCH_RESTORE', False, 'WITHIN_CAPACITY'),
    ('SUCCEEDED', 'COMPLETED', 'SUBMIT_BATCH_RESTORE', False, 'WITHIN_CAPACITY'),
    ('FAILED', 'RESTORE_REQUEST_FAILED', 'SUBMIT_BATCH_RESTORE', False, 'WITHIN_CAPACITY'),
    ('READY', 'READY_FOR_RESTORE', 'PREPARE_STANDARD', False, 'WITHIN_CAPACITY'),
])
def test_new_restore_preflight_waits_for_existing_submission_evidence(
        session, monkeypatch, prior_task_state, wave_status, kind, covered, expected):
    from app import express_admission

    _, _, _, _, _, _, point = pilot(session, monkeypatch)
    _, prior, _, _ = queued(session, 'temporarily-restored')
    _, candidate, _, _ = queued(session, 'next-restore')
    prior.status = wave_status
    prior.batch_job_id = 'durable-job'
    previous_task = main.Task(wave_id=prior.id, kind=kind, state=prior_task_state, attempts=1)
    previous_attempt = main.RestoreAttempt(wave_id=prior.id, aws_region='us-east-1', job_id='durable-job')
    session.add_all([previous_task, previous_attempt])
    point['payload']['occupancy']['additional_bytes'] = 0
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    session.commit()
    if covered:
        point['payload']['observed_submissions'] = [previous_task.id]

    decision = express_admission.preflight(session, candidate, 5_000_000_000, True)

    assert decision.reason == expected
    assert decision.allow == (expected == 'WITHIN_CAPACITY')
    assert previous_task.state == prior_task_state and previous_task.attempts == 1
    assert prior.status == wave_status and previous_attempt.job_id == 'durable-job'
    assert session.scalars(select(main.RestoreAttempt)).all() == [previous_attempt]
    assert session.scalar(select(main.Task.id).where(main.Task.wave_id == candidate.id)) is None


def test_submission_recheck_ignores_pristine_and_proven_held_tasks_but_not_possible_aws_calls(session):
    from app import express_admission as admission

    _, wave, _, _ = queued(session, 'issuing-archive')
    _, other, _, _ = queued(session, 'queued-archive')
    current = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='RUNNING')
    waiting = main.Task(wave_id=other.id, kind='SUBMIT_BATCH_RESTORE', state='READY')
    session.add_all([current, waiting])
    session.commit()
    assert not admission.awaiting_capture(session, {}, issuing_task_id=current.id)
    assert admission.awaiting_capture(session, {})
    session.add(main.RestoreAttempt(wave_id=other.id, aws_region='us-east-1', manifest_etag='etag'))
    session.commit()
    assert admission.awaiting_capture(session, {}, issuing_task_id=current.id)
    waiting.error = f'{admission.CAPACITY_HOLD_PREFIX}RESTORE_RISK'
    session.commit()
    assert not admission.awaiting_capture(session, {}, issuing_task_id=current.id)
    other.batch_job_id = 'already-issued'
    session.commit()
    assert admission.awaiting_capture(session, {}, issuing_task_id=current.id)
    other.batch_job_id = None
    waiting.state = 'RUNNING'
    session.commit()
    assert admission.awaiting_capture(session, {}, issuing_task_id=current.id)


@pytest.mark.parametrize('reason', ['paused_source', 'archived_project'])
def test_inactive_express_owner_does_not_win_dispatch(session, monkeypatch, reason):
    from app import real_worker
    source, _, obj, item, task, settings, _ = pilot(session, monkeypatch)
    assert priority.candidate(session, {source.id}, main.utcnow()) == item
    owner, field, value = ((source, 'status', 'PAUSED') if reason == 'paused_source'
                           else (source.migration_project, 'archived_at', main.utcnow()))
    original = getattr(owner, field)
    setattr(owner, field, value)
    session.commit()
    for claim in (False, True):
        assert priority.candidate(session, {source.id}, main.utcnow(), claim=claim) is None
    assert real_worker.claim_continuous_transfer_batch(session, source, settings, task) == []
    session.rollback()
    assert item.attempts == 0 and obj.transfer_progress_bytes == 1024
    assert obj.multipart_upload_id == 'checkpoint' and not item.lease_token
    setattr(owner, field, original)
    session.commit()
    assert real_worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]
    assert item.attempts == 1 and item.lease_token and obj.multipart_upload_id == 'checkpoint'


def test_paused_express_does_not_hold_restore_but_live_lease_is_charged(session, monkeypatch):
    from app import express_admission
    source, wave, obj, item, _, _, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'archive')
    archive.restore_days = 1
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    def admit():
        session.flush()
        return express_admission.preflight(session, archive, 8_250_000_000_000, False)
    assert admit().reason == 'EXPRESS_PRESSURE'
    wave.status = 'PAUSED'
    assert admit().reason == 'NO_EXPRESS'
    item.state = 'LEASED'
    item.lease_expires_at = main.utcnow()+timedelta(minutes=1)
    assert admit().reason == 'RESTORE_RISK'
    item.state = 'READY'
    wave.status = 'TRANSFER_DRAINING'
    source.continuous_transfer_drain_requested = True
    assert admit().reason == 'NO_EXPRESS'
    source.continuous_transfer_drain_requested = False
    source.migration_project.status = 'PAUSED'
    assert admit().reason == 'NO_EXPRESS'


def test_postgres_idle_restore_admission_shares_the_express_barrier(session, monkeypatch):
    from sqlalchemy import event
    from sqlalchemy.orm import Session
    from app import express_admission

    if session.bind.dialect.name != 'postgresql':
        pytest.skip('requires independent PostgreSQL transactions and row locks')
    _, _, _, item, _, _, _ = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'new-restore')
    item.state = 'CANCELLED'
    session.commit()
    lane = main.RuntimeLaneControlState
    lock = select(lane.id).where(lane.id == 1).with_for_update(skip_locked=True)
    def admit():
        return express_admission.preflight(session, candidate, 5_000_000_000, True)

    with Session(session.bind) as claimant:
        assert claimant.scalar(lock) == 1
        assert admit().reason == 'CONTROLLER_UNAVAILABLE'
    session.rollback()
    assert admit().reason == 'NO_EXPRESS'
    with Session(session.bind) as claimant:
        assert claimant.scalar(lock) is None
    session.rollback()

    connection = session.connection()
    def publish_new_demand(_connection, _cursor, statement, *_args):
        if 'runtime_lane_control_state' in statement and 'FOR UPDATE' in statement:
            with Session(session.bind) as writer, writer.begin():
                writer.get(main.TransferQueueItem, item.id).state = 'READY'

    event.listen(connection, 'before_cursor_execute', publish_new_demand)
    try:
        decision = admit()
        assert not decision.allow and decision.reason == 'EXPRESS_DEMAND_CHANGED'
    finally:
        event.remove(connection, 'before_cursor_execute', publish_new_demand)


def test_idle_restore_admission_can_start_before_controller_exists(session):
    from app import express_admission

    _, candidate, _, _ = queued(session, 'first-restore')
    decision = express_admission.preflight(session, candidate, 5_000_000_000, True)
    assert decision.allow and decision.reason == 'NO_EXPRESS'


@pytest.mark.parametrize('hold', ['regional_route', 'aws_authentication', 'paused_source', 'archived_project',
                                 'origin_bucket', 'destination_bucket', 'destination_prefix', 'unconfirmed_create',
                                 'other_pilot_batch'])
def test_undispatchable_wave_releases_unclaimed_pressure_but_keeps_live_lease(session, monkeypatch, hold):
    from app import express_admission

    source, wave, obj, item, _, _, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'archive')
    archive.restore_days = 1
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    def admit():
        return express_admission.preflight(session, archive, 8_250_000_000_000, False)

    assert admit().reason == 'EXPRESS_PRESSURE'
    if hold == 'paused_source':
        source.status = 'PAUSED'
    elif hold == 'archived_project':
        source.migration_project.archived_at = main.utcnow()
    elif hold == 'regional_route':
        source.aws_bucket_region = None
    elif hold == 'aws_authentication':
        from botocore.exceptions import ClientError
        error = ClientError({'Error': {'Code': 'InvalidClientTokenId'}}, 'AssumeRole')
        assert main.aws_auth_blocker.record_failure(session, source, error)
    elif hold == 'origin_bucket':
        source.s3_bucket = 'different-bucket'
    elif hold == 'destination_bucket':
        source.destination_bucket = 'different-destination'
    elif hold == 'unconfirmed_create':
        obj.multipart_upload_id = None
        obj.multipart_upload_marker = 'e' * 32
    elif hold == 'other_pilot_batch':
        from app.express_pilot_scope import ApprovedBatch
        session.execute(main.incremental_pipeline.batch_runs.insert().values(
            run_id=wave.pipeline_run_id, job_id=10, priority=0))
        monkeypatch.setattr(priority, 'APPROVED_BATCH', ApprovedBatch(
            11, source.migration_project_id, source.id, 'approved/', source.destination_bucket,
            source.destination_prefix, 1, item.size_bytes, 'e' * 64))
    else:
        source.destination_prefix = 'different-prefix/'
    session.commit()
    assert admit().reason == 'NO_EXPRESS'
    item.state = 'LEASED'
    item.lease_expires_at = main.utcnow() + timedelta(minutes=1)
    session.commit()
    verdict = admit()
    assert verdict.reason == 'RESTORE_RISK' and not verdict.allow
    assert item.state == 'LEASED' and item.lease_expires_at is not None


@pytest.mark.parametrize('scope_result, small, expected', [
    (True, False, 'EXPRESS_PRESSURE'), (False, False, 'NO_EXPRESS'),
    (None, False, 'PILOT_SCOPE_UNVERIFIED'), (True, True, 'NO_EXPRESS'),
])
def test_restore_admission_rechecks_scoped_future_pressure(session, monkeypatch, scope_result, small, expected):
    from app import express_admission, real_worker as worker
    from app.express_pilot_scope import ApprovedBatch
    from sqlalchemy.exc import OperationalError

    source, wave, obj, item, _, _, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'scope-pressure')
    obj.multipart_upload_marker, obj.multipart_part_size = 'confirmed', worker.DIRECT_SHA_LIMIT
    archive.restore_days = 1
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    session.execute(main.incremental_pipeline.batch_runs.insert().values(
        run_id=wave.pipeline_run_id, job_id=11, priority=0))
    approved = ApprovedBatch(11, source.migration_project_id, source.id, 'approved/',
                            source.destination_bucket, source.destination_prefix, 1, item.size_bytes, 'e' * 64)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', approved)

    def verify(self, db, *, propagate_database_error):
        assert self is approved and db is session and propagate_database_error
        if scope_result is None:
            raise OperationalError(None, None, RuntimeError('scope read failed'))
        return scope_result

    monkeypatch.setattr(ApprovedBatch, 'matches', verify)
    if small:
        item.size_bytes = obj.size_bytes = worker.DIRECT_SHA_LIMIT
    session.commit()
    before = item.state
    verdict = express_admission.preflight(session, archive, 8_250_000_000_000, False)
    assert verdict.reason == expected and verdict.allow is (expected == 'NO_EXPRESS')
    assert session.get(main.TransferQueueItem, item.id).state == before


def test_restore_pressure_excludes_only_blocked_credential_context(session, monkeypatch):
    from botocore.exceptions import ClientError
    from app import express_admission

    blocked, _, _, blocked_item, _, _, _ = pilot(session, monkeypatch, name='blocked-express')
    healthy, _, _, healthy_item, _, _, point = pilot(session, monkeypatch, name='healthy-express')
    _, archive, _, _ = queued(session, 'ordinary-restore')
    archive.restore_days = 1
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    assert blocked.aws_region == healthy.aws_region
    assert blocked.aws_connection_id != healthy.aws_connection_id
    incident = ClientError({'Error': {'Code': 'InvalidClientTokenId'}}, 'AssumeRole')
    assert main.aws_auth_blocker.record_failure(session, blocked, incident)
    session.commit()

    def admit():
        return express_admission.preflight(session, archive, 8_250_000_000_000, False)

    # The healthy item still consumes the narrow residual capacity. A
    # region-wide exclusion would wrongly report no Express pressure.
    assert admit().reason == 'EXPRESS_PRESSURE'
    healthy_item.state = 'CANCELLED'
    session.commit()
    assert admit().reason == 'NO_EXPRESS'
    # A still-live lease from the blocked context was admitted earlier
    # and remains accounted even when no future file can be dispatched.
    blocked_item.state = 'LEASED'
    blocked_item.lease_expires_at = main.utcnow() + timedelta(minutes=1)
    session.commit()
    assert admit().reason == 'RESTORE_RISK'
    assert blocked_item.state == 'LEASED' and healthy_item.state == 'CANCELLED'


def test_restore_admission_rejects_mismatched_or_extended_publication(session, monkeypatch):
    from app import express_admission as admission, restore_slack
    _, _, obj, item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'restore-lifetime')
    at = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    samples = [main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
               aggregate_mbps=900, active_workers=2) for age in (10, 20, 30)]
    session.add_all(samples)
    session.commit()
    sample_rows = restore_slack.recent_samples(session.connection())
    observed = restore_slack.observe(dict(waves=[], total_remaining_bytes=0, basis='test'), sample_rows, at)
    budget = dict(observed, healthy_samples=2, sample_basis=restore_slack.sample_basis(sample_rows),
                  occupancy=dict(leased_objects=0, batches={}, additional_bytes=0))
    point.update(computed_at=at, payload=budget)

    def check():
        return admission.preflight(session, candidate, 5*10**12, True)

    assert check().allow
    point['computed_at'] = at - timedelta(seconds=1)
    assert not check().allow
    point['computed_at'] = at
    expiry = budget['valid_until']
    at = expiry
    assert not check().allow
    budget['valid_until'] = expiry + timedelta(seconds=1)
    assert not check().allow
    budget['sample_at'] = budget['observed_at']
    assert not check().allow
    budget['valid_until'] = at + restore_slack.TTL
    assert not check().allow
    assert obj.multipart_upload_id == 'checkpoint' and item.state != 'LEASED'
    assert session.scalar(select(main.RestoreAttempt.id)) is None


def test_idle_lane_warms_only_safe_ordinary_restore_without_measured_rate(session, monkeypatch):
    from app import express_admission as admission, restore_slack
    source, _, _, item, _, _, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'cold')
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, reason='MISSING_SAMPLES',
                  conservative_mbps=None, pending_restore_bytes=0, healthy_samples=0)
    budget['occupancy']['additional_bytes'] = 0
    def check():
        return admission.preflight(session, archive, 5*10**12, True, legacy_safe=True)
    assert check().reason == 'ORDINARY_COLD_START'
    for invalid in (None, False, 1):
        budget['restored_bytes'] = invalid
        assert not check().allow
    budget['restored_bytes'] = 0
    assert not priority.candidate(session, {source.id}, main.utcnow(), claim=True)
    assert not admission.preflight(session, archive, 5*10**12, True).allow
    assert not admission.preflight(session, archive, 5*10**12, False, legacy_safe=True).allow
    budget['pending_restore_bytes'] = 10
    assert not check().allow
    budget['pending_restore_bytes'] = 0
    _, _, _, urgent = queued(session, 'arrived-after-publication', restored=True, expires=True)
    urgent.restore_expires_at = main.utcnow() + timedelta(minutes=5)
    urgent.predicted_transfer_seconds = 120
    session.commit()
    assert check().reason == 'RESTORE_RISK'
    assert urgent.state == 'READY' and urgent.attempts == 0
    urgent.state = 'TRANSFERRED'
    session.commit()
    assert check().reason == 'ORDINARY_COLD_START'
    archive.restore_days = 0
    assert not check().allow
    archive.restore_days = 4
    point['computed_at'] -= restore_slack.TTL
    assert not check().allow


@pytest.mark.parametrize('change,reason', [
    ('elapsed', 'STALE_BUDGET'), ('cold_elapsed', 'STALE_BUDGET'),
    ('corrected', 'UNKNOWN_BUDGET'), ('new_sample', 'UNKNOWN_BUDGET'),
    ('limit', 'BANDWIDTH_LIMIT_CHANGED'), ('lease_elapsed', 'OCCUPANCY_UNCERTAIN'),
    ('buffer-change', 'RESTORE_RISK'),
])
def test_restore_admission_checks_capacity_after_demand_read(session, monkeypatch, change, reason):
    from sqlalchemy.orm import Session
    from app import express_admission as admission, restore_slack

    _, _, obj, item, _, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'next-archive')
    if change == 'buffer-change':
        _, _, _, protected = queued(session, 'near-boundary', restored=True, expires=True)
        protected.restore_expires_at = main.utcnow() + timedelta(hours=10)
        protected.predicted_transfer_seconds = 10
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, pending_restore_bytes=0,
                  bandwidth_limit_mbps=settings.max_throughput_mbps)
    budget['occupancy']['additional_bytes'] = 0
    if change == 'cold_elapsed':
        budget.update(reason='MISSING_SAMPLES', healthy_samples=0, conservative_mbps=None)
    else:
        measurements = [main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2) for age in (0, 10, 20)]
        session.add_all(measurements)
        session.flush()
        budget['sample_basis'] = restore_slack.sample_basis(restore_slack.recent_samples(session.connection()))
    if change == 'lease_elapsed':
        item.state, item.lease_token, item.lease_expires_at = 'LEASED', 'busy', now + timedelta(seconds=1)
    session.commit()
    before = item.state, item.attempts, item.lease_token, obj.multipart_upload_id

    def admit():
        return admission.preflight(session, candidate, 5*10**12, True, legacy_safe=True)

    assert admit().allow
    session.commit()
    deadline = admission.demand_deadline

    def during_preflight(*args):
        nonlocal now
        result = deadline(*args)
        now += timedelta(seconds=30 if change in ('elapsed', 'cold_elapsed') else 1)
        if change in ('limit', 'corrected', 'new_sample', 'buffer-change'):
            def change_input(db):
                if change == 'limit':
                    db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
                elif change == 'buffer-change':
                    db.get(main.RuntimeSettings, 1).continuous_transfer_min_buffer_seconds = 5 * 3600
                elif change == 'corrected':
                    db.get(main.RuntimeLaneMeasurement, measurements[1].id).aggregate_mbps = 10
                else:
                    db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=10, active_workers=2))
                db.flush()
            if session.bind.dialect.name == 'postgresql':
                with Session(session.bind) as writer, writer.begin():
                    change_input(writer)
            else:
                change_input(session)
        return result

    monkeypatch.setattr(admission, 'demand_deadline', during_preflight)
    decision = admit()
    assert not decision.allow and decision.reason == reason
    assert (item.state, item.attempts, item.lease_token, obj.multipart_upload_id) == before
    assert session.scalar(select(main.RestoreAttempt.id)) is None


@pytest.mark.parametrize('defer_column', ['available_at', 'retry_at'])
def test_restore_admission_respects_the_express_retry_horizon(session, monkeypatch, defer_column):
    from app import express_admission as admission
    _, _, _, item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'restore-retry-horizon')
    candidate.restore_days = 1
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    budget['occupancy']['additional_bytes'] = 0
    item.available_at = now
    if defer_column == 'retry_at':
        item.state = 'RETRY_WAIT'
    item.size_bytes = 2 * 10**12
    deadline = now + timedelta(days=1)

    def admit():
        return admission.preflight(session, candidate, 7 * 10**12, False)

    setattr(item, defer_column, deadline + timedelta(seconds=1))
    session.commit()
    assert admit().reason == 'WITHIN_CAPACITY'
    # The deferred 2 TB cannot affect the first deadline. At day two
    # the 7 + 7 + 2 TB fit, but 7 + 8 + 2 TB exceed the available 16.92 TB.
    set_slack(budget, 99200, size=7 * 10**12)
    assert admit().reason == 'WITHIN_CAPACITY'
    set_slack(budget, 89200, size=8 * 10**12)
    assert admit().reason == 'EXPRESS_PRESSURE'
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    setattr(item, defer_column, deadline)
    session.commit()
    assert admit().reason == 'EXPRESS_PRESSURE'
    assert not session.scalar(select(main.RestoreAttempt.id))


def test_late_retry_does_not_spend_an_earlier_restore_window(session, monkeypatch):
    from app import express_admission as admission

    _, _, _, item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'later-restore')
    candidate.restore_days = 2
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    early = now + timedelta(days=1)
    budget = point['payload']
    set_slack(budget, 300, size=8_250_000_000_000)
    budget['occupancy']['additional_bytes'] = 0
    item.state = 'RETRY_WAIT'
    item.available_at = now
    item.retry_at = early + timedelta(microseconds=1)
    session.commit()
    assert admission.preflight(session, candidate, 7 * 10**12, False).reason == 'WITHIN_CAPACITY'
    item.retry_at = early
    session.commit()
    assert admission.preflight(session, candidate, 7 * 10**12, False).reason == 'EXPRESS_PRESSURE'
    assert not session.scalar(select(main.RestoreAttempt.id))


def test_retry_reaches_candidate_deadline_during_scope_check(session, monkeypatch):
    from app import express_admission as admission

    _, _, _, item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'shifted-deadline')
    candidate.restore_days = 1
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    item.retry_at = now + timedelta(days=1, seconds=1)
    item.state = 'RETRY_WAIT'
    session.commit()

    def decide():
        return admission.preflight(session, candidate, 8_250_000_000_000, False)

    assert decide().reason == 'WITHIN_CAPACITY'
    aggregate = admission._queued_demand

    def delayed(*args):
        nonlocal now
        result = aggregate(*args)
        now += timedelta(seconds=1)
        return result

    monkeypatch.setattr(admission, '_queued_demand', delayed)
    assert decide().reason == 'EXPRESS_PRESSURE'


def test_fragmented_retries_never_truncate_demand(session, monkeypatch):
    from app import express_admission as admission, restore_slack

    item = queued(session, 'earlier-express')[3]
    peer = queued(session, 'later-express')[3]
    now = main.utcnow()
    # Exercise the aggregate directly with two independent eligible groups.
    item.retry_at, peer.retry_at = now + timedelta(seconds=1), now + timedelta(seconds=2)
    item.size_bytes, peer.size_bytes = 100, 200
    session.commit()
    q = main.TransferQueueItem

    def demand():
        return admission._queued_demand(session, q, q.id.in_([item.id, peer.id]), q.size_bytes,
                                        now, now + timedelta(days=1))

    ready, groups = demand()
    assert ready == 0 and sorted(size for _, size in groups) == [100, 200]
    monkeypatch.setattr(restore_slack, 'MAX_GROUPS', 1)
    assert demand() == (300, [])


def reserve_reconciled_parts(session, monkeypatch):
    """The published STANDARD remainder predates Raiju's remote reconciliation."""
    from app import express_window_reservation as windows
    windows.metadata.create_all(session.connection())
    source, wave, obj, item, _, _, point = pilot(session, monkeypatch)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    part = 64 * 1024**2
    obj.etag = 'source-id'
    obj.size_bytes = item.size_bytes = 5 * part
    obj.transfer_progress_bytes = part
    batch = main.TransferDispatchBatch(source_id=source.id, wave_id=wave.id)
    session.add(batch)
    session.flush()
    item.dispatch_batch_id = batch.id
    item.state, item.lease_token, item.lease_expires_at = 'LEASED', 'worker', now + timedelta(minutes=1)
    session.commit()
    key = str(item.id)
    charge = dict(batch_id=batch.id, object_id=obj.id, source_id=source.id, wave_id=wave.id,
                  size_bytes=item.size_bytes, remaining_bytes=part)
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, pending_restore_bytes=0,
                  occupancy=dict(leased_objects=1, batches={key: batch.id}, additional_bytes=part,
                                 standard_charges={key: charge}))
    grant = windows.reserve(session, item.id, item.lease_token, (part,) * 4,
        observe=lambda db: (budget, 0, None), clock=lambda: now, checkpoint_guard_seconds=5)
    assert grant.reserved_bytes == 4 * part and grant.covered_bytes == part
    session.commit()
    return item, point, grant


def test_restore_admission_prices_only_proven_reservation_overlap(session, monkeypatch):
    from app import express_admission, express_window_reservation as windows
    item, point, grant = reserve_reconciled_parts(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'next-restore')
    candidate.restore_days = 1
    busy = point['payload']['occupancy']
    charge = busy['standard_charges'][str(item.id)]

    def decide(spare):
        # At 800 Mbps after the safety margin, one day allows 8.28 TB.
        return express_admission.preflight(session, candidate, 8_280_000_000_000 - spare, True)

    assert decide(200_000_000).reason == 'RESTORE_RISK'
    assert decide(400_000_000).remaining_seconds == 1
    # Without matching per-dispatch evidence, charge the whole reservation
    # on top of the aggregate. Three seconds of cost become four.
    busy['standard_charges'] = {}
    assert decide(400_000_000).reason == 'RESTORE_RISK'
    busy['standard_charges'] = {str(item.id): dict(charge, object_id=item.object_id + 1)}
    assert decide(400_000_000).reason == 'RESTORE_RISK'
    busy['standard_charges'] = {str(item.id): charge}
    busy['additional_bytes'] = charge['remaining_bytes'] = grant.reserved_bytes
    assert decide(400_000_000).remaining_seconds == 1
    assert session.scalar(select(windows.reservation.c.token)) == grant.token
    assert not session.scalar(select(main.RestoreAttempt.id))


def test_restore_admission_accounts_for_unsettled_parts_after_lease_recovery(session, monkeypatch):
    from app import express_admission, express_window_reservation as windows
    source, _, _, item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'held-bytes-restore')
    candidate.restore_days = 1
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point.update(snapshot(now))
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, pending_restore_bytes=0)
    budget['occupancy']['additional_bytes'] = 0
    candidate_bytes = 8_279_600_000_000  # Four seconds remain after the 1 h safety margin.
    size = 256 * 1024**2
    item.size_bytes = size
    item.state, item.lease_token, item.lease_expires_at = 'LEASED', 'original', now + timedelta(minutes=1)
    session.execute(windows.reservation.insert().values(
        id=1, token='d'*32, item_id=item.id, lease_token='original', part_count=4,
        reserved_bytes=size, valid_until=now - timedelta(seconds=1)))
    session.commit()

    def preflight(amount=candidate_bytes, **kwargs):
        return express_admission.preflight(session, candidate, amount, True, **kwargs)

    verdict = preflight()
    assert verdict.reason == 'WITHIN_CAPACITY' and verdict.remaining_seconds == 1
    item.state, item.lease_token, item.lease_expires_at = 'MULTIPART_RESUME', None, None
    session.commit()
    assert preflight() == verdict
    # Queue lease recovery is not remote settlement. Even if this item is
    # no longer eligible in the queue, its issued window still takes capacity.
    item.state, item.lease_token, item.lease_expires_at = 'CANCELLED', None, None
    session.commit()
    assert preflight() == verdict
    assert preflight(8_279_900_000_000).reason == 'RESTORE_RISK'
    budget.update(reason='MISSING_SAMPLES', conservative_mbps=None, healthy_samples=0)
    assert not preflight(5_000_000_000, legacy_safe=True).allow
    assert session.scalar(select(windows.reservation.c.token)) == 'd'*32
    assert not session.scalar(select(main.RestoreAttempt.id))
    assert item.state == 'CANCELLED'


@pytest.mark.parametrize('queue_state, minutes_to_expiry', [
    (None, 5), ('READY', 5), ('CANCELLED', 5), (None, -1), ('CANCELLED', -1),
])
def test_measured_restore_admission_rechecks_urgent_work_after_publication(
        session, monkeypatch, queue_state, minutes_to_expiry):
    from app import express_admission

    source, _, _, express_item, _, _, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'measured-new-restore')
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    def admit():
        return express_admission.preflight(session, candidate, 5*10**12, continuity_due=True)

    assert admit().reason == 'WITHIN_CAPACITY'
    _, wave, obj, protected = queued(session, 'fresh-urgency', restored=True, expires=True)
    obj.restore_expires_at = protected.restore_expires_at = main.utcnow() + timedelta(minutes=minutes_to_expiry)
    protected.predicted_transfer_seconds = 120
    if queue_state is None:
        session.delete(protected)
    else:
        protected.state = queue_state
    session.commit()
    assert admit().reason == 'RESTORE_RISK'
    assert not priority.candidate(session, {source.id}, main.utcnow())
    if minutes_to_expiry < 0:
        # The existing reconciliation handles reapproval; Express must not
        # generate a restore or charge the old expiry again after that gate.
        wave.restore_reapproval_required = True
        wave.status = 'RESTORE_REAPPROVAL_REQUIRED'
        session.commit()
        assert obj.state == 'RESTORED'
        assert admit().reason == 'WITHIN_CAPACITY'
        assert priority.candidate(session, {source.id}, main.utcnow()) == express_item
    if queue_state:
        assert protected.state == queue_state and protected.attempts == 0 and not protected.lease_token
        protected.state = 'TRANSFERRED'
    obj.state = 'TRANSFERRED'
    assert session.scalar(select(main.RestoreAttempt.id)) is None
    session.commit()
    assert admit().reason == 'WITHIN_CAPACITY'


@pytest.mark.parametrize('state, missing', [
    ('READY', True), ('RETRY_WAIT', False), ('MULTIPART_RESUME', True), ('AVAILABLE', False),
])
def test_earlier_object_deadline_protects_queued_restore(session, monkeypatch, state, missing):
    from app import express_admission

    source, _, _, item, _, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'new-restore')
    _, wave, obj, protected = queued(session, 'prior-restore', restored=True, expires=not missing)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    protected.state = state
    protected.predicted_transfer_seconds = 3600
    protected.retry_at = now + timedelta(minutes=10) if state == 'RETRY_WAIT' else None
    # Six hours of viable slack, including this file's own copy and retry time.
    boundary = now + timedelta(hours=7, seconds=720 + settings.continuous_transfer_min_buffer_seconds)
    obj.restore_expires_at = boundary
    session.commit()
    assert main.enqueue_available_transfer_objects(session, wave) == 0
    assert express_admission.preflight(session, candidate, 5*10**12, True).reason == 'RESTORE_RISK'
    assert priority.candidate(session, {source.id}, now) is None
    assert protected.state == state and not protected.lease_token and not protected.attempts
    assert session.scalar(select(main.RestoreAttempt.id)) is None
    obj.restore_expires_at = boundary + timedelta(seconds=1)
    session.commit()
    assert express_admission.preflight(session, candidate, 5*10**12, True).reason == 'WITHIN_CAPACITY'
    assert priority.candidate(session, {source.id}, now) == item
    # The reverse discrepancy must never relax the original queue veto.
    protected.restore_expires_at = boundary
    session.commit()
    assert priority.risk_pending(session, settings, now)
    protected.restore_expires_at = None
    obj.restore_expires_at = now + timedelta(minutes=5)
    obj.is_current_revision = False
    session.commit()
    assert not priority.risk_pending(session, settings, now)
    assert not item.lease_token and not item.attempts


@pytest.mark.parametrize('state, deadline_source', [
    ('RESTORED', 'object'), ('TRANSFERRING', 'object'), ('TRANSFERRING', 'queue'),
])
def test_urgent_lease_stays_protected_until_delivery(session, monkeypatch, state, deadline_source):
    from app import express_admission, real_worker

    source, _, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'next-restore')
    _, _, archive, peer = queued(session, 'running-restore', restored=True)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    peer.predicted_transfer_seconds = 120
    deadline = now + timedelta(minutes=30)
    archive.restore_expires_at = deadline if deadline_source == 'object' else now + timedelta(days=2)
    peer.restore_expires_at = deadline if deadline_source == 'queue' else None
    session.commit()
    assert priority.risk_pending(session, settings, now)
    peer.state, peer.lease_token, peer.lease_expires_at = 'LEASED', 'other-worker', now + timedelta(minutes=2)
    archive.state = state
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).reason == 'RESTORE_RISK'
    assert priority.candidate(session, {source.id}, now) is None
    assert not real_worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert peer.lease_token == 'other-worker' and archive.state == state
    assert not item.lease_token and not item.attempts and obj.multipart_upload_id == 'checkpoint'
    # A confirmed delivery awaiting queue reconciliation no longer competes for bandwidth.
    archive.state = 'TRANSFERRED'
    archive.transferred_at = now
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).allow
    assert priority.candidate(session, {source.id}, now) == item
    assert real_worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]


@pytest.mark.parametrize('state,tier', [
    ('READY', 'GLACIER'), ('RETRY_WAIT', 'DEEP_ARCHIVE'),
    ('MULTIPART_RESUME', 'GLACIER'), ('LEASED', 'DEEP_ARCHIVE'),
    ('AVAILABLE', 'GLACIER'),
])
def test_undated_temporary_restore_blocks_only_until_reconciled(session, monkeypatch, state, tier):
    from app import express_admission, real_worker

    source, _, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'new-restore')
    _, _, archive, peer = queued(session, 'undated', restored=True)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    archive.storage_class = tier
    peer.state, peer.predicted_transfer_seconds = state, 120
    if state == 'LEASED':
        peer.lease_token, peer.lease_expires_at = 'other-worker', now + timedelta(minutes=2)
        archive.state = 'TRANSFERRING'
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).reason == 'RESTORE_RISK'
    assert priority.candidate(session, {source.id}, now) is None
    assert not real_worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert not item.lease_token and not item.attempts and obj.multipart_upload_id == 'checkpoint'
    assert peer.state == state and not peer.attempts
    for untimed in ('STANDARD', 'INTELLIGENT_TIERING', 'INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS'):
        archive.storage_class = untimed
        session.flush()
        assert not priority.risk_pending(session, settings, now)
    archive.storage_class = tier
    archive.restore_expires_at = now + timedelta(days=2)
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).allow
    assert priority.candidate(session, {source.id}, now) == item
    assert real_worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]


@pytest.mark.parametrize('tier,cancelled', [('GLACIER', False), ('DEEP_ARCHIVE', True)])
def test_undated_restore_before_queue_insertion_protects_live_lane(session, monkeypatch, tier, cancelled):
    from app import express_admission, real_worker

    source, _, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'new-restore')
    other, _, archive, peer = queued(session, 'not-enqueued', restored=True)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    archive.storage_class = tier
    if cancelled:
        peer.state = 'CANCELLED'
    else:
        session.delete(peer)
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).reason == 'RESTORE_RISK'
    assert priority.candidate(session, {source.id}, now) is None
    assert not real_worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert not item.attempts and not item.lease_token and obj.multipart_upload_id == 'checkpoint'
    assert archive.state == 'RESTORED' and archive.restore_expires_at is None
    assert not session.scalar(select(main.RestoreAttempt.id))
    for field, value in [('storage_class', 'STANDARD'), ('storage_class', 'INTELLIGENT_TIERING'),
                         ('state', 'TRANSFERRED'), ('is_current_revision', False), ('wave_id', None)]:
        original = getattr(archive, field)
        setattr(archive, field, value)
        session.flush()
        assert not priority.risk_pending(session, settings, now)
        setattr(archive, field, original)
    other.archived_at = now
    session.flush()
    assert not priority.risk_pending(session, settings, now)
    other.archived_at = None
    archive.restore_expires_at = now + timedelta(minutes=3)
    session.flush()
    assert priority.risk_pending(session, settings, now)
    archive.restore_expires_at = now + timedelta(days=2)
    session.flush()
    assert priority.risk_pending(session, settings, now)  # Missing service time is not a free copy.
    archive.planned_transfer_seconds = 120
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).allow
    assert real_worker.claim_continuous_transfer_batch(session, source, settings, task) == [item]


@pytest.mark.parametrize('cancelled,seconds,retry', [(False, 3600, 720), (True, 10, 60)])
def test_prequeue_slack_matches_enqueued_restore(session, monkeypatch, cancelled, seconds, retry):
    from app import express_admission, real_worker

    source, _, checkpoint, item, task, settings, point = pilot(session, monkeypatch)
    _, candidate, _, _ = queued(session, 'next-restore')
    _, wave, obj, peer = queued(session, 'before-refill', restored=True)
    now = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    if cancelled:
        peer.state = 'CANCELLED'
    else:
        session.delete(peer)
    obj.planned_transfer_seconds = seconds
    boundary = now + timedelta(hours=6, seconds=settings.continuous_transfer_min_buffer_seconds + seconds + retry)
    obj.restore_expires_at = boundary + timedelta(seconds=1)
    session.commit()
    assert priority.candidate(session, {source.id}, now) == item
    obj.restore_expires_at = boundary
    session.commit()
    assert express_admission.preflight(session, candidate, 10**12, True).reason == 'RESTORE_RISK'
    assert priority.candidate(session, {source.id}, now) is None
    assert not real_worker.claim_continuous_transfer_batch(session, source, settings, task)
    assert not item.attempts and not item.lease_token and checkpoint.multipart_upload_id == 'checkpoint'
    assert main.enqueue_available_transfer_objects(session, wave, now) == 1
    session.commit()
    assert priority.risk_pending(session, settings, now)
    assert not session.scalar(select(main.RestoreAttempt.id))


def test_postgres_undated_index_online_preparation_and_refusal(session):
    from app import express_restore_index as sparse, maintenance
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Concurrent builds require PostgreSQL')
    assert sparse.status(session.connection()) == 'READY'
    session.connection().exec_driver_sql(f'DROP INDEX {sparse.NAME}')
    session.commit()
    with pytest.raises(ValueError):
        sparse.prepare(session.bind)
    assert sparse.status(session.connection()) == 'MISSING'
    session.commit()
    assert sparse.prepare(session.bind, confirmed=True) == 'READY'
    assert sparse.prepare(session.bind, confirmed=True) == 'READY'
    session.connection().exec_driver_sql(f'ALTER INDEX {sparse.NAME} RENAME TO parked_index')
    session.connection().exec_driver_sql(f'CREATE INDEX {sparse.NAME} ON objects (wave_id, id, source_id)')
    session.commit()
    assert sparse.prepare(session.bind, confirmed=True) == 'INCOMPATIBLE'
    assert not session.scalar(select(maintenance.operations.c.id))


def test_postgres_risk_with_mixed_deadlines(session, record_property):
    from time import perf_counter
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL risk cost')
    source, wave, _, soon = queued(session, 'near', restored=True, expires=True)
    settings = main.runtime_settings(session)
    now = main.utcnow()
    soon.restore_expires_at = now + timedelta(hours=12)
    soon.predicted_transfer_seconds = 5
    ids = range(1000, 8999)
    size = 50_000_000_000
    session.execute(main.ObjectRecord.__table__.insert(), [
        dict(id=i, source_id=source.id, wave_id=wave.id, object_key=f'archive/{i}',
             storage_class='DEEP_ARCHIVE', state='RESTORED', size_bytes=size) for i in ids])
    q = main.TransferQueueItem
    session.execute(q.__table__.insert(), [
        dict(source_id=source.id, project_id=source.migration_project_id, wave_id=wave.id,
             object_id=i, size_bytes=size, state='READY', predicted_transfer_seconds=4*3600,
             restore_expires_at=now+timedelta(hours=48)) for i in ids])
    session.commit()
    timings = []
    for _ in range(40):
        start = perf_counter()
        assert not priority.risk_pending(session, settings, now)
        timings.append(1000 * (perf_counter()-start))
    p95 = sorted(timings)[37]
    record_property('express_risk_ms_p95', p95)
    print(f'EXPRESS_RISK_8000 p95_ms={p95:.2f}')
    session.execute(q.__table__.update().where(q.object_id == ids[-1]).values(
        restore_expires_at=None))
    assert priority.risk_pending(session, settings, now)
    session.execute(q.__table__.update().where(q.object_id == ids[-1]).values(
        state='RETRY_WAIT', restore_expires_at=now+timedelta(hours=5)))
    assert priority.risk_pending(session, settings, now)


def test_parked_express_backlog_does_not_fill_ordinary_refresh_page(session, monkeypatch):
    from sqlalchemy import func

    source, wave, obj, item, _, _, _ = pilot(session, monkeypatch)
    _, _, _, ordinary = queued(session, 'same-source', source=source, score=0)
    # A disabled pilot must not push the ordinary candidate off the page.
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    ids = range(1000, 8999)
    session.execute(main.ObjectRecord.__table__.insert(), [
        dict(id=i, source_id=source.id, wave_id=wave.id, object_key=f'approved/{i}',
             storage_class='STANDARD', state='RESTORED', size_bytes=obj.size_bytes) for i in ids])
    q = main.TransferQueueItem
    session.execute(q.__table__.insert(), [
        dict(source_id=source.id, project_id=source.migration_project_id, wave_id=wave.id,
             object_id=i, size_bytes=obj.size_bytes, state='READY', priority_score=20) for i in ids])
    session.commit()
    assert main.refresh_transfer_queue_priorities(session, source.id) == 1
    session.commit()
    session.expire_all()
    assert ordinary.priority_score > 0 and ordinary.state == 'READY'
    assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'checkpoint'
    assert session.scalar(select(func.count()).select_from(q).where(
        q.wave_id == wave.id, q.lease_token.is_(None), q.attempts == 0)) == 8000
    assert main.select_global_transfer_lane_candidate(session, {source.id}) == ordinary


def test_postgres_400tb_admission_cost_and_recovery(session, monkeypatch, record_property):
    from time import perf_counter
    from app import express_admission as admission, restore_slack
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL admission cost')
    source, wave, _, _, _, _, point = pilot(session, monkeypatch)
    _, archive, _, _ = queued(session, 'bulk')
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    budget['occupancy']['additional_bytes'] = 0
    ids = range(1000, 8999)
    size = 50_000_000_000
    session.execute(main.ObjectRecord.__table__.insert(), [
        dict(id=i, source_id=source.id, wave_id=wave.id, object_key=f'approved/{i}',
             storage_class='STANDARD', state='RESTORED', size_bytes=size) for i in ids])
    q = main.TransferQueueItem
    session.execute(q.__table__.insert(), [
        dict(source_id=source.id, project_id=source.migration_project_id, wave_id=wave.id,
             object_id=i, size_bytes=size, state='READY') for i in ids])
    session.commit()
    archive_id = archive.id
    at = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    timings = []
    for tick in range(60):
        archive = session.get(main.Wave, archive_id)
        at += timedelta(seconds=20)
        point['computed_at'] = budget['observed_at'] = at
        budget['valid_until'] = at + timedelta(seconds=30)
        session.add_all(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2) for age in ((40, 20, 0) if not tick else (0,)))
        session.flush()
        budget['sample_basis'] = restore_slack.sample_basis(restore_slack.recent_samples(session.connection()))
        start = perf_counter()
        decision = admission.preflight(session, archive, 5*10**12, tick == 59)
        timings.append(1000 * (perf_counter()-start))
        assert decision.reason == ('PROTECT_CONTINUITY' if tick == 59 else 'EXPRESS_PRESSURE')
        session.commit()
    p95 = sorted(timings)[56]
    record_property('express_admission_ms_p95', p95)
    print(f'EXPRESS_PREFLIGHT_8000 p95_ms={p95:.2f}')
    session.execute(q.__table__.update().where(q.wave_id == wave.id).values(state='TRANSFERRED'))
    session.commit()
    assert admission.preflight(session, archive, 5*10**12, False).reason == 'NO_EXPRESS'


def _park_express(monkeypatch, session, mode, source, wave, item):
    from app.express_pilot_scope import ApprovedBatch
    from app.real_worker import DIRECT_SHA_LIMIT
    if mode == 'rollback':
        monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
        return
    job_id = 11
    session.execute(main.incremental_pipeline.batch_runs.insert().values(
        run_id=wave.pipeline_run_id, job_id=job_id, priority=0))
    if mode == 'direct':
        item.size_bytes = session.get(main.ObjectRecord, item.object_id).size_bytes = DIRECT_SHA_LIMIT
    elif mode == 'missing-marker':
        obj = session.get(main.ObjectRecord, item.object_id)
        obj.multipart_part_size = DIRECT_SHA_LIMIT
        assert obj.multipart_upload_id and obj.multipart_upload_marker is None
    elif mode in ('future', 'deadline'):
        obj = session.get(main.ObjectRecord, item.object_id)
        obj.multipart_part_size, obj.multipart_upload_marker = DIRECT_SHA_LIMIT, 'marker'
        if mode == 'future':
            item.available_at = main.utcnow() + timedelta(minutes=5)
        else:
            item.restore_expires_at = main.utcnow() + timedelta(days=3)
    elif mode == 'orphan-part':
        obj = session.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id = obj.multipart_upload_marker = obj.multipart_part_size = None
        session.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
                    size_bytes=DIRECT_SHA_LIMIT, etag='preserved', checksum_sha256='preserved'))
    approval = ApprovedBatch(job_id + int(mode == 'other-batch'), source.migration_project_id,
        source.id, 'approved/', source.destination_bucket, source.destination_prefix,
        1, item.size_bytes, 'e' * 64)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', approval)


@pytest.mark.parametrize('mode', ['rollback', 'other-batch', 'direct', 'missing-marker', 'orphan-part',
                                  'future', 'deadline'])
def test_parked_express_does_not_starve_ordinary_dispatchers(session, monkeypatch, mode):
    from app import real_worker as worker
    source, wave, obj, item, task, settings, _ = pilot(session, monkeypatch)
    _park_express(monkeypatch, session, mode, source, wave, item)
    task.state = 'READY'
    task.available_at = main.utcnow() - timedelta(minutes=2)
    # Reproduce the 64-row selection boundary without provisioning 64 accounts.
    session.add_all(main.Task(wave_id=wave.id, kind=task.kind, available_at=task.available_at)
                    for _ in range(63))
    normal_source, normal_wave, _, normal = queued(session, 'ordinary')
    session.add(main.Task(wave_id=normal_wave.id, kind=task.kind))
    session.commit()
    kinds = frozenset({'TRANSFER_CONTINUOUS'})
    claimed = worker.claim_task(session, 300, kinds)
    assert claimed and claimed.wave_id == normal_wave.id
    assert worker._continuous_ready_item_count(session, source.id, main.utcnow()) == 0
    assert worker._continuous_global_ready_item_count(session, main.utcnow()) == 1
    assert worker.claim_continuous_transfer_batch(session, normal_source, settings, claimed) == [normal]
    assert item.state == 'MULTIPART_RESUME' and not item.lease_token and not item.attempts
    if mode == 'orphan-part':
        assert obj.multipart_upload_id is None
        assert session.get(main.MultipartCheckpointPart, (obj.id, 1)).etag == 'preserved'
    else:
        assert obj.multipart_upload_id == 'checkpoint'


@pytest.mark.parametrize('mode', ['rollback', 'other-batch', 'direct', 'missing-marker', 'orphan-part'])
def test_parked_express_anchor_can_still_serve_same_source(session, monkeypatch, mode):
    from app import real_worker as worker
    source, wave, obj, item, task, settings, _ = pilot(session, monkeypatch)
    _park_express(monkeypatch, session, mode, source, wave, item)
    task.state = 'SUCCEEDED'
    session.commit()
    assert not worker.ensure_transfer_task(session, wave, settings)
    task.state = 'READY'
    _, _, _, normal = queued(session, 'same-source', source=source)
    session.commit()
    assert worker.claim_task(session, 300, frozenset({task.kind})) == task
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [normal]
    assert not item.lease_token


def test_real_claim_holds_scope_and_falls_back_to_normal(session, monkeypatch):
    from app import real_worker as worker
    source, wave, obj, item, task, settings, point = pilot(session, monkeypatch)
    _, _, _, normal = queued(session, 'ordinary', source=source)
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == item.id
    obj.storage_class = 'DEEP_ARCHIVE'
    session.commit()
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [normal]
    assert item.state == 'MULTIPART_RESUME' and not item.lease_token


def test_explicit_rank_overrides_source_and_survives_retry(session):
    source, wave, obj, item, run, config = prepare(session)
    source.business_priority = 20
    config.parameters_json = json.dumps(dict(pipeline_priority=1))
    priority.freeze(session, wave, run, config, source)
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    assert json.loads(item.priority_details_json)['business_priority'] == 5
    item.state = 'RETRY_WAIT'
    session.commit()
    main.refresh_transfer_queue_priorities(session, source.id)
    session.commit()
    result = json.loads(item.priority_details_json)
    assert result['business_priority'] == 5 and result['effective_priority'] == 1
    assert main.select_global_transfer_lane_candidate(session, {source.id}).id == item.id


@pytest.mark.parametrize('invalid', ['route', 'object'])
def test_invalid_head_does_not_hide_healthy_express_work(session, monkeypatch, invalid):
    from app import express_decisions, real_worker as worker

    first, _, first_obj, first_item, _, _, _ = pilot(session, monkeypatch, name='first-p0')
    healthy, _, healthy_obj, healthy_item, task, settings, _ = pilot(session, monkeypatch, name='healthy-p0')
    now = main.utcnow()
    first_item.available_at = now - timedelta(seconds=2)
    healthy_item.available_at = now - timedelta(seconds=1)
    if invalid == 'route':
        first.destination_prefix = 'changed/'
    else:
        # Same wave and source: only the first item is outside its scope.
        first = healthy
        first_item = main.TransferQueueItem(source_id=healthy.id, project_id=healthy.migration_project_id,
            wave_id=task.wave_id, state='MULTIPART_RESUME', size_bytes=healthy_item.size_bytes,
            available_at=now-timedelta(seconds=2))
        first_obj = main.ObjectRecord(source_id=healthy.id, wave_id=task.wave_id, object_key='other/file',
            destination_object_key='other/file', state='RESTORED', storage_class='STANDARD',
            size_bytes=healthy_item.size_bytes, restored_at=now, multipart_upload_id='other-checkpoint')
        session.add(first_obj)
        session.flush()
        first_item.object_id = first_obj.id
        session.add(first_item)
    session.commit()
    holds = []
    winner = priority.candidate(session, {first.id, healthy.id}, now, holds=holds)
    assert winner.id == healthy_item.id
    assert [(entry[1], entry[2]) for entry in holds] == [(first_item.id, 'SCOPE_CHANGED')]
    assert session.scalar(select(express_decisions.history.c.id)) is None
    assert worker.claim_continuous_transfer_batch(session, healthy, settings, task) == [healthy_item]
    session.commit()
    assert not first_item.lease_token and first_item.attempts == 0
    assert healthy_obj.multipart_upload_id == 'checkpoint'


def test_smaller_express_file_can_use_slack_without_restarting_older_file(session, monkeypatch):
    from app import express_decisions, real_worker as worker

    source, wave, large, first, task, settings, point = pilot(session, monkeypatch)
    monkeypatch.setattr(priority, 'MAX_CANDIDATE_SCOPE_PROBES', 2)
    now = main.utcnow()
    set_slack(point['payload'], 100)
    small = main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key='approved/small',
        destination_object_key='approved/small', state='RESTORED', storage_class='STANDARD',
        size_bytes=5_000_000_000, restored_at=now)
    session.add(small)
    session.add_all(main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'approved/large-{i}',
        destination_object_key=f'approved/large-{i}', state='RESTORED', storage_class='STANDARD',
        size_bytes=large.size_bytes, restored_at=now-timedelta(seconds=1))
        for i in range(3))
    session.flush()
    main.enqueue_available_transfer_objects(session, wave)
    second = session.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == small.id))
    first.available_at = now - timedelta(seconds=2)
    session.commit()

    holds = []
    assert priority.candidate(session, {source.id}, now, holds=holds) == second
    assert [(item, reason) for _, item, reason, _ in holds] == [(first.id, 'INSUFFICIENT_SLACK')]
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [second]
    reasons = session.execute(select(express_decisions.history.c.queue_item_id, express_decisions.history.c.reason)
                              .order_by(express_decisions.history.c.id)).all()
    assert reasons == [(first.id, 'INSUFFICIENT_SLACK'), (second.id, 'RESERVED')]
    assert first.attempts == 0 and first.lease_token is None
    assert large.multipart_upload_id == 'checkpoint'
    set_slack(point['payload'], 600)
    assert worker.claim_continuous_transfer_batch(session, source, settings, task) == [first]
    assert large.multipart_upload_id == 'checkpoint'


def test_many_changed_routes_do_not_exhaust_candidate_probe_limit(session, monkeypatch):
    monkeypatch.setattr(priority, 'MAX_CANDIDATE_SCOPE_PROBES', 2)
    held = [pilot(session, monkeypatch, name=f'changed-route-{i}') for i in range(3)]
    source, _, _, expected, _, _, _ = pilot(session, monkeypatch, name='unchanged-route')
    now = main.utcnow()
    for blocked, _, _, item, _, _, _ in held:
        blocked.destination_prefix = 'moved/'
        item.available_at = now - timedelta(minutes=1)
    expected.available_at = now
    session.commit()
    holds = []
    winner = priority.candidate(session, {source.id, *(row[0].id for row in held)}, now, holds=holds)
    assert winner.id == expected.id
    assert len(holds) == 1 and holds[0][2] == 'SCOPE_CHANGED'
    assert all(item.lease_token is None and item.attempts == 0 for _, _, _, item, _, _, _ in held)


def test_shared_credential_hold_does_not_exhaust_candidate_probe_limit(session, monkeypatch):
    from botocore.exceptions import ClientError

    monkeypatch.setattr(priority, 'MAX_CANDIDATE_SCOPE_PROBES', 2)
    held = [pilot(session, monkeypatch, name=f'blocked-context-{i}') for i in range(3)]
    healthy, _, _, expected, _, _, _ = pilot(session, monkeypatch, name='healthy-context')
    anchor = held[0][0]
    now = main.utcnow()
    for source, _, _, item, _, _, _ in held:
        source.aws_connection = anchor.aws_connection
        source.aws_connection_region = anchor.aws_connection_region
        item.available_at = now-timedelta(minutes=1)
    expected.available_at = now
    session.flush()
    assert main.aws_auth_blocker.record_failure(session, anchor,
        ClientError({'Error': {'Code': 'InvalidClientTokenId'}}, 'AssumeRole'))
    session.commit()
    assert main.aws_auth_blocker.blocked_source_ids(session) == {row[0].id for row in held}
    holds = []
    assert priority.candidate(session, {healthy.id, *(row[0].id for row in held)}, now, holds=holds) == expected
    assert [(row[1], row[2]) for row in holds] == [(held[0][3].id, 'AUTH_BLOCKED')]
    assert all(not item.lease_token for _, _, _, item, _, _, _ in held)


def test_reject_unapproved_and_changed_scope(session):
    source, wave, obj, item, run, config = prepare(session)
    run.selection_prefix = ''
    with pytest.raises(ValueError):
        priority.freeze(session, wave, run, config, source)
    assert session.scalar(select(priority.policies.c.wave_id)) is None
    run.selection_prefix = 'approved/'
    priority.freeze(session, wave, run, config, source)
    for target, field, value in [(source, 'destination_bucket', 'other'),
            (source, 'destination_prefix', 'other'), (source, 's3_bucket', 'other'),
            (obj, 'storage_class', 'GLACIER'), (obj, 'is_current_revision', False),
            (obj, 'object_key', 'approved-other/key'), (obj, 'destination_object_key', 'different'),
            (obj, 'restore_requested_at', main.utcnow())]:
        old = getattr(target, field)
        setattr(target, field, value)
        with pytest.raises(ValueError, match='outside'):
            main.enqueue_available_transfer_objects(session, wave)
        assert item.state == 'CANCELLED'
        setattr(target, field, old)
