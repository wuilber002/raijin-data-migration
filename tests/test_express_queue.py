import asyncio
import json
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import perf_counter

import pytest
from sqlalchemy import event, text

from app import main, express_queue as queue, express_priority, console_read_models as rm
from test_console_read_models_integration import fixture
from test_console_read_models import settle
from test_console_observability import wave
from test_console_read_models_postgres import postgres
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres
from express_test_window import set_slack


@pytest.mark.parametrize('database', ['fixture', 'pipeline_postgres'])
def test_queue_batches_group_blocks_and_include_future_waves(request, database, monkeypatch):
    from app import restore_slack

    engine, factory, project, source = request.getfixturevalue(database)
    with engine.connect() as c:
        assert rm.read_snapshot(c, queue.SCOPE, 0)['payload'] is None
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    with factory.begin() as session:
        session.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                        aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
        for i, (job, state, priority) in enumerate(((21, 'TRANSFERRED', 0), (21, 'FAILED', 0),
                                                  (22, None, 0), (23, 'TRANSFERRED', 1))):
            run = main.DynamicPipelineRun(source_id=source, status='COMPLETED' if i == 0 else 'IN_PROGRESS')
            session.add(run)
            session.flush()
            session.execute(queue.inc.batch_runs.insert().values(run_id=run.id, job_id=job, priority=priority))
            config = main.WaveCreationConfiguration(id=500+i, source_id=source,
                pipeline_run_id=run.id, mode='incremental-batch', parameters_json=json.dumps(dict(
                    pipeline_priority=priority, incremental_job_id=job, parent_configuration_id=201,
                    _configuration_data=dict(objects=1, size_bytes=50_000_000_000))))
            session.add(config)
            session.flush()
            if state:
                active = wave(session, source, name=f'express-{i}', status='TRANSFER_DRAINING',
                              pipeline_run_id=run.id, creation_configuration_id=config.id)
                queue.express_decisions.record(session, active.id, 100+i, 'RESTORE_RISK', rm.now())
                if i == 1:
                    queue.express_decisions.record(session, active.id, 150, 'RESERVED', rm.now())
                obj = main.ObjectRecord(source_id=source, wave_id=active.id, object_key=f'work-{i}',
                    storage_class='STANDARD', state=state, size_bytes=50_000_000_000)
                session.add(obj)
                if i == 1:
                    active.active_transfer_workers = 1
                    session.flush()
                    leased = main.ObjectRecord(source_id=source, wave_id=active.id,
                        object_key='active-worker', storage_class='STANDARD', state='RESTORED', size_bytes=0)
                    session.add(leased)
                    session.flush()
                    session.add(main.TransferQueueItem(id=900, source_id=source, project_id=project,
                        wave_id=active.id, object_id=leased.id, size_bytes=0, state='LEASED'))
                    config.parameters_json = json.dumps(dict(pipeline_priority=0, incremental_job_id=job,
                        parent_configuration_id=201, _configuration_data=dict(objects=2, size_bytes=50_000_000_000)))
    settle(engine)
    with engine.connect() as c:
        report = rm.read_snapshot(c, queue.SCOPE, 0)['payload']
        assert report['state'] == 'READY'
        assert report['objects'] == 4 and report['bytes'] == 150_000_000_000
        assert report['confirmed_objects'] == report['failed_objects'] == 1
        assert report['bytes_percent'] == pytest.approx(100/3)
        pipeline, = report['pipelines']
        assert (pipeline['project_id'], pipeline['source_id'], pipeline['configuration_id']) == (project, source, 201)
        recent, older = pipeline['batches']
        assert recent['job_id'] == 22 and recent['objects_percent'] == 0
        assert older['job_id'] == 21 and older['objects_percent'] == pytest.approx(100/3)
        assert recent['decision'] is None and older['decision']['item_id'] == 150
        assert older['decision']['reason'] == 'RESERVED'
        assert older['recent_hold']['item_id'] == 101 and older['recent_hold']['reason'] == 'RESTORE_RISK'
        assert report['active_raijus'] == pipeline['active_raijus'] == older['active_raijus'] == 1
        assert recent['active_raijus'] == 0
        assert report['budget_reason'] == 'RECOVERING'
        assert report['budget_sample_basis'] == restore_slack.sample_basis(restore_slack.recent_samples(c))
        assert 'parameters_json' not in json.dumps(report)
    if database == 'pipeline_postgres':
        verify_concurrent_readers(engine, factory)
        verify_http_readers(engine, factory, monkeypatch)
    # A pause does not create a dispatch decision or revoke a running lease.
    # The summary must not turn a past reservation into a current status.
    for paused in (True, False):
        stamp += timedelta(seconds=1)
        with factory.begin() as session:
            wave_id = session.get(main.TransferQueueItem, 900).wave_id
            session.get(main.Wave, wave_id).status = 'PAUSED' if paused else 'TRANSFER_DRAINING'
        settle(engine)
        with engine.connect() as c:
            fresh = rm.read_snapshot(c, queue.SCOPE, 0)['payload']
            assert fresh['paused_wave_count'] == int(paused)
            recent, older = fresh['pipelines'][0]['batches']
            assert recent['paused_wave_ids'] == []
            assert older['paused_wave_ids'] == ([wave_id] if paused else [])
            assert older['decision']['reason'] == 'RESERVED'
            assert older['leased_objects'] == older['active_raijus'] == 1
    for held in (True, False):
        stamp += timedelta(seconds=1)
        with factory.begin() as session:
            session.get(main.Source, source).status = 'PAUSED' if held else 'CONFIGURED'
            session.get(main.MigrationProject, project).continuous_transfer_drain_requested = held
            session.get(main.RuntimeSettings, 1).continuous_transfer_drain_requested = held
        settle(engine)
        with engine.connect() as c:
            fresh = rm.read_snapshot(c, queue.SCOPE, 0)['payload']
            assert fresh['global_drain'] is held
            assert fresh['pipelines'][0]['owner_holds'] == (['PROJECT_DRAIN', 'SOURCE_PAUSED'] if held else [])
            assert fresh['paused_wave_count'] == 0
    for workers, expected in ((0, 0), (2, None), (1, 1)):
        # No new rate sample or queue event: only the wave allocation changes.
        stamp += timedelta(seconds=1)
        with factory.begin() as session:
            item = session.get(main.TransferQueueItem, 900)
            session.get(main.Wave, item.wave_id).active_transfer_workers = workers
        settle(engine)
        with engine.connect() as c:
            point = rm.read_snapshot(c, queue.SCOPE, 0)
            assert restore_slack.timestamp(point['computed_at']) == stamp
            fresh = point['payload']
            assert fresh['leased_objects'] == 1 and fresh['confirmed_objects'] == 1
            assert fresh['active_raijus'] == expected
            assert fresh['pipelines'][0]['batches'][1]['active_raijus'] == expected
    with factory() as session:
        health = dict(availability='AVAILABLE', generation=rm.state(session.connection())['generation'])
        monkeypatch.setattr(main.console_read_admission, 'read_projection',
                            lambda *a, **kw: {'waves': [], 'read_model': health})
        assert queue.read(session, dict(health, generation='obsolete')) == {'state': 'PREPARING'}
        assert queue.read(session, dict(health, availability='STALE'))['state'] == 'STALE'
        assert 'express' not in main.transfer_queue(session, project_id=project)
        assert main.transfer_queue(session)['express']['objects'] == 4
        future = rm.now() + timedelta(minutes=1)
        monkeypatch.setattr(rm, 'now', lambda: future)
        expired = main.transfer_queue(session)['express']
        assert expired['state'] == 'STALE' and expired['minimum_slack_seconds'] is None
        assert expired['budget_reason'] == 'STALE_BUDGET'


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_incomplete_express_publication_hides_capacity(request, backend, monkeypatch):
    from app import restore_slack

    engine, factory, _, source = request.getfixturevalue(backend)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
        active = wave(db, source)
        obj = main.ObjectRecord(source_id=source, wave_id=active.id, object_key='archive',
            storage_class='GLACIER', state='RESTORED', size_bytes=10**9,
            restore_expires_at=stamp + timedelta(hours=10))
        db.add(obj)
        db.flush()
        oid = obj.id
    settle(engine)

    def read():
        with factory() as db:
            control = rm.state(db.connection())
            return queue.read(db, dict(generation=control['generation'], availability='AVAILABLE'))

    stamp += timedelta(seconds=2)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=stamp, aggregate_mbps=900, active_workers=2))
    settle(engine)
    healthy = read()
    assert healthy['budget_reason'] == 'OBSERVED' and healthy['observed_rates']['free'] > 0
    original = rm._store

    # No new measurements: only the protected deadline changes.
    def change_deadline(remaining, failed_scope=None):
        nonlocal stamp
        def fail_write(connection, control, scope, *args, **kwargs):
            original(connection, control, scope, *args, **kwargs)
            if scope == failed_scope:
                connection.execute(text('SELECT * FROM nonexistent_express_test_table'))

        stamp += timedelta(seconds=1)
        with monkeypatch.context() as patch:
            if failed_scope:
                patch.setattr(rm, '_store', fail_write)
            with factory.begin() as db:
                db.get(main.ObjectRecord, oid).restore_expires_at = stamp + remaining
            settle(engine)
        return read()

    old = change_deadline(timedelta(minutes=10), queue.SCOPE)
    with engine.connect() as conn:
        assert rm.read_snapshot(conn, restore_slack.SCOPE, 0)['payload']['reason'] == 'AT_RISK'
    assert old['state'] == 'STALE' and old['budget_reason'] == 'STALE_BUDGET'
    assert old['minimum_slack_seconds'] is old['observed_rates'] is None
    assert old['published_at'] == healthy['published_at'] and 'budget_remaining_ms' not in old
    if backend == 'pipeline_postgres':
        gate = rm.panels.configure_reader(engine, 'transfer-queue', 0, promote=True)
        assert gate['matches'] and gate['promoted']
        def check_queue(payload):
            assert payload['express'] == old
        verify_http_readers(engine, factory, monkeypatch, check_queue=check_queue, sample_reads=0)

    newer = change_deadline(timedelta(hours=11), restore_slack.SCOPE)
    assert newer['published_at'] == stamp.isoformat()
    assert newer['state'] == 'STALE' and newer['budget_reason'] == 'STALE_BUDGET'
    assert newer['minimum_slack_seconds'] is newer['observed_rates'] is None
    with engine.connect() as conn:
        assert rm.read_snapshot(conn, restore_slack.SCOPE, 0)['payload']['reason'] == 'AT_RISK'

    risk = change_deadline(timedelta(minutes=9))
    assert risk['budget_reason'] == 'AT_RISK' and risk['state'] == 'READY'
    old = change_deadline(timedelta(hours=10), queue.SCOPE)
    assert old['state'] == 'STALE' and old['budget_reason'] == 'AT_RISK'
    assert old['risk_recalculation_pending'] and old['budget_point'] == risk['budget_point']
    assert old['minimum_slack_seconds'] is old['observed_rates'] is None
    assert old['budget_remaining_ms'] == risk['budget_remaining_ms'] - 1000
    stamp += timedelta(seconds=30)
    assert read()['budget_reason'] == 'STALE_BUDGET'


def test_inflight_parts_tolerate_kei_control_pin_not_capacity_write(pipeline_postgres, monkeypatch):
    from app.express_admission_trace import trace
    from sqlalchemy import select
    from app import restore_slack

    engine, factory, _, _ = pipeline_postgres
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    for ages in ((40, 20, 0), (0,)):
        with factory.begin() as db:
            db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                       aggregate_mbps=900, active_workers=2) for age in ages)
        settle(engine)
        stamp += timedelta(seconds=2)
    with engine.begin() as kei:
        assert kei.scalar(select(rm.control.c.id).where(rm.control.c.id == 1)
                          .with_for_update(key_share=True)) == 1
        with factory() as db:
            assert express_priority.published(db, claim=True) is None
            assert express_priority.published(db, claim=True, inflight_parts=True)
            assert express_priority.published(db, claim=True, import_claim=True)
        s = rm.snapshots.c
        assert kei.scalar(select(s.version).where(s.scope_type == restore_slack.SCOPE)
                          .with_for_update()) is not None
        with factory() as db:
            assert express_priority.published(db, claim=True, inflight_parts=True) is None
            details = {}
            with trace(details):
                assert express_priority.published(db, claim=True, import_claim=True) is None
            assert details['cause'] == 'PUBLICATION_LOCK_BUSY'


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
@pytest.mark.parametrize('phase', ['prepare', 'publish', 'cutover'])
def test_failed_budget_within_ttl_requires_new_observations(request, backend, monkeypatch, phase):
    from app import express_shadow, restore_slack

    engine, factory, _, source = request.getfixturevalue(backend)
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)

    def measure(*ages):
        with factory.begin() as db:
            db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                       aggregate_mbps=900, active_workers=2) for age in ages)
        settle(engine)
        return express_shadow.sample(engine)['state']

    assert measure(40, 20, 0) == 'RECOVERING'
    stamp += timedelta(seconds=2)
    assert measure(0) == 'STABLE'
    with factory() as db:
        saved = express_priority.published(db, claim=True)
        assert saved and saved['payload']['healthy_samples'] == 2
        identity = (saved['generation'], saved['version'], saved['computed_at'])

    stamp += timedelta(seconds=1)
    if phase == 'cutover':
        from app import console_generation_cutover as cutover, console_generation_validation as validation
        from sqlalchemy import select, update
        with engine.begin() as connection:
            active = rm.state(connection)
            for scope in (queue.SCOPE, restore_slack.SCOPE, restore_slack.FAILURE_SCOPE):
                comparison = validation.fresh(connection, active, scope, 0, stamp)
                assert comparison['budget']['healthy_samples'] == 0
                assert comparison['budget']['reason'] == 'OBSERVED'
                assert ('queue' in comparison) == (scope == queue.SCOPE)
                with pytest.raises(ValueError, match='Unknown validation scope'):
                    validation.fresh(connection, active, scope, 1, stamp)
            with pytest.raises(ValueError, match='Unknown validation scope'):
                validation.fresh(connection, active, 'express/unknown', 0, stamp)
            assert connection.scalar(express_priority.publication_query(*identity)) is not None
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=active['version']+1))
            cutover._fence_express(connection, rm.state(connection), stamp)
            jobs = rm.facts.panel_jobs.c
            assert connection.scalar(select(jobs.requested_version).where(
                jobs.tenant_id == active['tenant_id'], jobs.family == 'observability',
                jobs.scope_id == 0)) == active['version'] + 1
        assert express_shadow.sample(engine)['state'] == 'NO_CURRENT_POINT'
        with factory() as db:
            assert express_priority.published(db, claim=True) is None
            assert db.scalar(express_priority.publication_query(*identity)) is None
            assert rm.read_snapshot(db.connection(), restore_slack.SCOPE, 0)['payload'] == saved['payload']
        stamp += timedelta(seconds=1)
        assert measure() == 'RECOVERING'
        stamp += timedelta(seconds=2)
        assert measure(0) == 'RECOVERING'
        stamp += timedelta(seconds=2)
        assert measure(0) == 'STABLE'
        return
    original = rm._store
    def fail_prepare(*args):
        raise ValueError('no estimate')

    def fail_publish(connection, control, scope, *args, **kwargs):
        original(connection, control, scope, *args, **kwargs)
        if scope == restore_slack.SCOPE:
            raise ValueError('write failed')

    with monkeypatch.context() as patch:
        if phase == 'prepare':
            patch.setattr(restore_slack, 'prepare', fail_prepare)
        else:
            patch.setattr(rm, '_store', fail_publish)
        with factory.begin() as db:
            active = wave(db, source)
            urgent = main.ObjectRecord(source_id=source, wave_id=active.id, object_key='urgent',
                storage_class='GLACIER', state='RESTORED', size_bytes=10**9,
                restore_expires_at=stamp + timedelta(minutes=10))
            db.add(urgent)
            db.flush()
            oid = urgent.id
        settle(engine)
    with factory() as db:
        assert rm.read_snapshot(db.connection(), restore_slack.SCOPE, 0)['payload'] == saved['payload']
        assert express_priority.published(db, claim=True) is None
        assert express_priority.published(db, claim=False) is None
        assert db.scalar(express_priority.publication_query(*identity)) is None
        report = queue.read(db, dict(generation=saved['generation'], availability='AVAILABLE'))
        assert report['state'] == 'STALE'
        assert report['observed_rates'] is report['minimum_slack_seconds'] is None
        assert report['budget_reason'] == ('AT_RISK' if phase == 'publish' else 'STALE_BUDGET')
    assert express_shadow.sample(engine)['state'] == 'NO_CURRENT_POINT'
    with factory.begin() as db:
        db.get(main.ObjectRecord, oid).restore_expires_at = stamp + timedelta(hours=10)
    # Recovery publication without new telemetry must not count the
    # measurement from before the failure towards the two required inputs.
    stamp += timedelta(seconds=1)
    assert measure() == 'RECOVERING'
    with factory() as db:
        recovered = express_priority.published(db, claim=True)['payload']
        assert recovered['healthy_samples'] == 0
        assert restore_slack.simulate(recovered, 50_000_000_000, stamp) == 'RECOVERING'
    stamp += timedelta(seconds=2)
    assert measure(0) == 'RECOVERING'
    with factory() as db:
        first = express_priority.published(db, claim=True)['payload']
        assert first['healthy_samples'] == 1
        assert restore_slack.simulate(first, 50_000_000_000, stamp) == 'RECOVERING'
    stamp += timedelta(seconds=2)
    assert measure(0) == 'STABLE'


def test_unreadable_previous_budget_cannot_hide_new_restore_risk(fixture, monkeypatch):
    from app import express_shadow, restore_slack

    engine, factory, _, source = fixture
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
    settle(engine)
    assert express_shadow.sample(engine)['state'] == 'RECOVERING'
    with engine.begin() as conn:
        target = rm.snapshots
        update = target.update().where(target.c.scope_type == restore_slack.SCOPE, target.c.scope_id == 0)
        assert conn.execute(update.values(payload_json='{')).rowcount == 1
    stamp += timedelta(seconds=1)
    with factory.begin() as db:
        active = wave(db, source)
        db.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key='urgent',
            storage_class='GLACIER', state='RESTORED', size_bytes=10**9,
            restore_expires_at=stamp + timedelta(minutes=10)))
    settle(engine)
    observation = express_shadow.sample(engine, explain=True)
    assert observation['state'] == 'AT_RISK' and observation['critical_window']['cumulative_bytes'] == 10**9
    with factory() as db:
        control = rm.state(db.connection())
        report = queue.read(db, dict(generation=control['generation'], availability='AVAILABLE'))
        assert report['budget_reason'] == 'AT_RISK' and report['minimum_slack_seconds'] < 0


def test_risk_without_open_batches_expires_with_measurement(fixture, monkeypatch):
    from fastapi.encoders import jsonable_encoder
    from app import restore_slack
    from app.console_read_panels import View
    _, factory, _, _ = fixture
    stamp = rm.now()
    expiry = stamp + timedelta(seconds=2)
    with factory.begin() as db:
        c = db.connection()
        control = rm.state(c)
        budget = dict(reason='AT_RISK', minimum_slack_seconds=-12, valid_until=expiry,
                 conservative_mbps=300, protected_mbps=300, free_mbps=0, windows=[
                     dict(expires_at=stamp + timedelta(hours=1), remaining_bytes=120,
                          pending_restore_bytes=40, cumulative_bytes=120, slack_seconds=-5),
                     dict(expires_at=stamp + timedelta(hours=2), remaining_bytes=180,
                          pending_restore_bytes=60, cumulative_bytes=300, slack_seconds=-12),
                 ])
        report = queue.prepare(View(c, control['tenant_id'], db), budget, stamp)
        assert report['pipelines'] == []
        rm._store(c, control, restore_slack.SCOPE, 0, control['version'], jsonable_encoder(budget), computed_at=stamp)
        rm._store(c, control, queue.SCOPE, 0, control['version'], jsonable_encoder(report), computed_at=stamp)
        health = dict(generation=control['generation'], availability='AVAILABLE')
        monkeypatch.setattr(rm, 'now', lambda: stamp)
        current = queue.read(db, health)
        assert current['budget_reason'] == 'AT_RISK'
        assert current['budget_remaining_ms'] == 2000
        assert current['published_at'] == stamp.isoformat()
        monkeypatch.setattr(rm, 'now', lambda: stamp + timedelta(seconds=1))
        same_point = queue.read(db, health)
        assert same_point['budget_point'] == current['budget_point']
        assert same_point['budget_remaining_ms'] == 1000
        assert current['observed_rates'] == dict(conservative=300, protected=300, free=0)
        assert current['critical_window'] == dict(
            window_expires_at=(stamp + timedelta(hours=2)).isoformat(),
            cumulative_bytes=300, conservative_mbps=300)
        monkeypatch.setattr(rm, 'now', lambda: expiry)
        stale = queue.read(db, health)
        assert stale['state'] == 'STALE' and stale['budget_reason'] == 'STALE_BUDGET'
        assert stale['published_at'] == current['published_at']
        assert stale['minimum_slack_seconds'] is None
        assert 'budget_remaining_ms' not in stale
        assert stale['critical_window'] is None
        assert stale['observed_rates'] is None
        observed = set_slack(dict(reason='OBSERVED', healthy_samples=1, observed_at=stamp, valid_until=expiry,
                                  conservative_mbps=300, protected_mbps=100, free_mbps=200), 120)
        recovering = queue.prepare(View(c, control['tenant_id'], db), observed, stamp)
        assert recovering['budget_reason'] == 'RECOVERING'
        assert 'observed_rates' not in recovering
        observed['windows'][0]['expires_at'] -= timedelta(minutes=5)
        bad = queue.prepare(View(c, control['tenant_id'], db), dict(observed, healthy_samples=2), stamp)
        assert bad['state'] == 'READY' and bad['budget_reason'] == 'UNKNOWN_BUDGET'
        assert bad['minimum_slack_seconds'] is None and 'observed_rates' not in bad


@pytest.mark.parametrize('reason', ['OBSERVED', 'AT_RISK'])
def test_new_inputs_hide_observed_capacity_without_hiding_batches(fixture, monkeypatch, reason):
    from fastapi.encoders import jsonable_encoder
    from app import restore_slack
    from app.console_read_panels import View

    _, factory, _, _ = fixture
    stamp = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: stamp)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
                    aggregate_mbps=900, active_workers=2) for age in (40, 20, 5))
        db.flush()
        c = db.connection()
        control = rm.state(c)
        samples = restore_slack.recent_samples(c)
        risk = reason == 'AT_RISK'
        slack_seconds = -60 if risk else 600
        free = 0 if risk else 210
        budget = dict(
            reason=reason, healthy_samples=2, minimum_slack_seconds=slack_seconds, observed_at=stamp,
            bandwidth_limit_mbps=1100,
            conservative_mbps=810, protected_mbps=810-free, free_mbps=free,
            windows=[dict(expires_at=stamp+timedelta(hours=1), remaining_bytes=100,
                          pending_restore_bytes=50, cumulative_bytes=100, slack_seconds=slack_seconds)],
            valid_until=stamp+timedelta(seconds=25), sample_basis=restore_slack.sample_basis(samples))
        if not risk:
            set_slack(budget, slack_seconds, size=100)
        payload = queue.prepare(View(c, control['tenant_id'], db), budget, stamp)
        extended = queue.prepare(View(c, control['tenant_id'], db),
            dict(budget, valid_until=stamp + restore_slack.TTL + timedelta(seconds=1)), stamp)
        if risk:
            assert extended['budget_reason'] == 'AT_RISK'
        else:
            assert extended['budget_reason'] == 'UNKNOWN_BUDGET'
            assert extended['minimum_slack_seconds'] is None and 'observed_rates' not in extended
        rm._store(c, control, restore_slack.SCOPE, 0, control['version'], jsonable_encoder(budget), computed_at=stamp)
        health = dict(generation=control['generation'], availability='AVAILABLE')
        if not risk:
            for reason_code in ('OBSERVED', 'RECOVERING'):
                legacy = dict(payload, budget_reason=reason_code, budget_valid_until=stamp+restore_slack.TTL)
                rm._store(c, control, queue.SCOPE, 0, control['version'], jsonable_encoder(legacy), computed_at=stamp)
                invalid = queue.read(db, health)
                assert invalid['budget_reason'] == 'UNKNOWN_BUDGET'
                assert invalid['minimum_slack_seconds'] is invalid['observed_rates'] is None
                assert invalid['pipelines'] == payload['pipelines']
        rm._store(c, control, queue.SCOPE, 0, control['version'], jsonable_encoder(payload), computed_at=stamp)
        current = queue.read(db, health)
        assert current['observed_rates']['free'] == free and current['minimum_slack_seconds'] == slack_seconds
        assert not current.get('risk_recalculation_pending')
        assert 'budget_sample_basis' not in current
        if not risk:
            # Recheck older Queue points already persisted before the worker update.
            for internal, displayed in ((900, 900), (810, 900), (None, None)):
                inconsistent = dict(payload, budget_conservative_mbps=internal,
                                    observed_rates=dict(payload['observed_rates'], conservative=displayed)
                                    if displayed else 'unreadable')
                rm._store(c, control, queue.SCOPE, 0, control['version'],
                          jsonable_encoder(inconsistent), computed_at=stamp)
                held = queue.read(db, health)
                assert held['budget_reason'] == 'UNKNOWN_BUDGET'
                assert held['minimum_slack_seconds'] is held['observed_rates'] is None
                assert held['pipelines'] == current['pipelines']
            rm._store(c, control, queue.SCOPE, 0, control['version'], jsonable_encoder(payload), computed_at=stamp)
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
        db.flush()
        capped = queue.read(db, health)
        assert capped['budget_reason'] == ('AT_RISK' if risk else 'BANDWIDTH_LIMIT_CHANGED')
        assert capped['minimum_slack_seconds'] is capped['observed_rates'] is None
        assert capped['pipelines'] == current['pipelines']
        assert 'budget_conservative_mbps' not in capped
        assert 'budget_bandwidth_limit_mbps' not in capped
        if risk:
            assert capped['risk_recalculation_pending']
            assert capped['critical_window'] == current['critical_window']
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = 1200
        db.flush()
        raised = queue.read(db, health)
        assert raised['budget_reason'] == capped['budget_reason']
        assert raised['minimum_slack_seconds'] is None
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = 1100
        db.get(main.RuntimeLaneMeasurement, samples[1].id).aggregate_mbps = 800
        db.flush()
        statements = []
        def capture(_connection, _cursor, sql, *_):
            statements.append(' '.join(sql.lower().split()))
        event.listen(c, 'before_cursor_execute', capture)
        try:
            waiting = queue.read(db, health)
        finally:
            event.remove(c, 'before_cursor_execute', capture)
        assert len(statements) == 2 and 'runtime_lane_measurements' in statements[1]
        assert all('from objects' not in sql for sql in statements)
        assert waiting['state'] == 'READY' and waiting['pipelines'] == current['pipelines']
        assert waiting['budget_reason'] == ('AT_RISK' if risk else 'NEW_INPUT')
        if risk:
            assert waiting['risk_recalculation_pending']
            assert waiting['critical_window'] == current['critical_window']
            assert waiting['budget_remaining_ms'] == 25000
        assert waiting['observed_rates'] is waiting['minimum_slack_seconds'] is None
        assert 'budget_sample_basis' not in waiting


def test_projection_cost_with_closed_history_and_active_batches(pipeline_postgres):
    from fastapi.encoders import jsonable_encoder
    from app.console_read_panels import View
    engine, factory, _, source = pipeline_postgres
    size = 50_000_000_000
    history, active = 800, 16
    ids = range(1000, 1000 + history + active)
    with engine.begin() as c:
        tenant = rm.state(c)['tenant_id']
        c.execute(main.DynamicPipelineRun.__table__.insert(), [
            dict(id=i, source_id=source, status='COMPLETED' if i < 1000 + history else 'IN_PROGRESS')
            for i in ids])
        c.execute(queue.inc.batch_runs.insert(), [dict(run_id=i, job_id=i, priority=0) for i in ids])
        c.execute(main.WaveCreationConfiguration.__table__.insert(), [
            dict(id=i, source_id=source, pipeline_run_id=i, mode='incremental-batch',
                 parameters_json=json.dumps(dict(pipeline_priority=0, incremental_job_id=i,
                    parent_configuration_id=201, _configuration_data=dict(objects=500, size_bytes=size*500))))
            for i in ids])
        current = list(ids)[-active:]
        c.execute(main.Wave.__table__.insert(), [
            dict(id=i, name=f'block-{i}', source_id=source, max_bytes=size*500, restore_days=3,
                 restore_tier='BULK', pipeline_run_id=i, creation_configuration_id=i,
                 status='PAUSED' if i % 2 else 'TRANSFER_DRAINING')
            for i in current])
        c.execute(rm.cells.insert(), [
            dict(tenant_id=tenant, scope_type='wave', scope_id=i, dimension='all:TRANSFERRED:STANDARD',
                 metrics_json=json.dumps(dict(objects=100, bytes=100*size, confirmed_objects=100,
                                              confirmed_bytes=100*size))) for i in current])
        # Mix a hold just inside the retained tail with one just outside it.
        # All rows share a timestamp to exercise the deterministic ID tie-break.
        stamp = rm.now()
        inside = current[::2]
        c.execute(queue.express_decisions.history.insert(), [
            dict(wave_id=wave_id, queue_item_id=step,
                 reason='INSUFFICIENT_SLACK' if step == (485 if wave_id in inside else 484) else 'RESERVED',
                 observed_at=stamp)
            for wave_id in current for step in range(501)])
    times, queries = [], []
    def capture(_connection, _cursor, sql, *_):
        queries.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        for iteration in range(20):
            with factory.begin() as db:
                c = db.connection()
                control = rm.state(c)
                stamp = rm.now()
                started = perf_counter()
                consistent = iteration % 2 == 0
                budget = set_slack(dict(reason='OBSERVED', healthy_samples=2,
                    observed_at=stamp, valid_until=stamp+timedelta(seconds=30),
                    conservative_mbps=800, protected_mbps=600, free_mbps=200), 600)
                if not consistent:
                    budget['windows'][0]['slack_seconds'] = 100
                report = queue.prepare(View(c, tenant, db), budget, stamp)
                assert report['state'] == 'READY' and report['objects'] == 8000
                assert report['bytes'] == 400_000_000_000_000 and report['confirmed_objects'] == 1600
                assert report['budget_reason'] == ('OBSERVED' if consistent else 'UNKNOWN_BUDGET')
                assert report['minimum_slack_seconds'] == (600 if consistent else None)
                assert ('observed_rates' in report) == consistent
                batches = [batch for pipeline in report['pipelines'] for batch in pipeline['batches']]
                assert len(batches) == active
                assert report['paused_wave_count'] == active // 2
                assert sorted(i for batch in batches for i in batch['paused_wave_ids']) == current[1::2]
                assert all(batch['decision']['item_id'] == 500 for batch in batches)
                assert {batch['job_id']: batch['recent_hold']['item_id'] for batch in batches
                        if batch['recent_hold']} == dict.fromkeys(inside, 485)
                rm._store(c, control, queue.SCOPE, 0, control['version'], jsonable_encoder(report), computed_at=stamp)
                times.append(1000 * (perf_counter()-started))
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert not any('from objects ' in sql or 'from incremental_discovery_items ' in sql for sql in queries)
    assert len(queries) <= 20 * 10
    print(f'Express 800 encerrados + 16 ativos: P95={sorted(times)[18]:.2f}ms; {len(queries)/20} comandos')
    with factory.begin() as db:
        db.execute(main.DynamicPipelineRun.__table__.update().values(status='COMPLETED'))
        report = queue.prepare(View(db.connection(), tenant, db), dict(reason='OBSERVED', healthy_samples=2,
                               minimum_slack_seconds=600), rm.now())
        assert report['pipelines'] == [] and report['objects'] == 0


def verify_concurrent_readers(engine, factory):
    gate = rm.panels.configure_reader(engine, 'transfer-queue', 0, promote=True)
    assert gate['matches'] and gate['promoted']
    barrier = Barrier(8, timeout=15)
    queries = []

    def capture(_connection, _cursor, sql, *_):
        queries.append(' '.join(sql.lower().split()))

    def read(_):
        with factory() as session:
            session.execute(text('SET TRANSACTION READ ONLY'))
            barrier.wait()
            started = perf_counter()
            report = main.transfer_queue(session)['express']
            assert report['confirmed_objects'] == 1 and report['objects'] == 4 and report['active_raijus'] == 1
            assert report['budget_reason'] == 'RECOVERING' and 'budget_sample_basis' not in report
            return (perf_counter() - started) * 1000

    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            times = sorted(pool.map(read, range(40)))
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    forbidden = ('sources', 'objects', 'transfer_queue_items', 'incremental_discovery_items', 'wave_creation_configurations')
    assert not [q for q in queries if any(f'{op} {table} ' in q for op in ('from', 'join') for table in forbidden)]
    assert sum('from runtime_lane_measurements ' in q for q in queries) == 40
    print(f'Queue global + Express: P95={times[37]:.2f}ms, {len(queries)/40} comandos/leitura')
    assert times[37] < 500


def verify_http_readers(engine, factory, monkeypatch, *, check_queue=None, sample_reads=1):
    import httpx
    from app.web_auth import load_web_auth_settings

    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    names = [f'express-reader-{i}' for i in range(8)]
    with factory.begin() as session:
        expires = main.utcnow() + timedelta(hours=1)
        for name in names:
            user = main.ConsoleUser(username=name, role='OPERATOR', password_hash='unused',
                                    must_change_password=False)
            session.add(user)
            session.flush()
            session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token(name),
                csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=expires, expires_at=expires))

    queries = []
    def capture(_connection, _cursor, sql, *_):
        queries.append(' '.join(sql.lower().split()))

    async def read(client):
        started = perf_counter()
        response = await client.get('/api/transfer-queue?operational=true&managed_read=true')
        elapsed = (perf_counter() - started) * 1000
        assert response.status_code == 200, response.text[:200]
        assert response.headers['X-Raijin-Read-State'] == 'AVAILABLE'
        payload = response.json()
        report = payload['express']
        assert 'budget_sample_basis' not in report
        if check_queue is None:
            assert report['confirmed_objects'] == 1 and report['objects'] == 4 and report['active_raijus'] == 1
            assert report['budget_reason'] == 'RECOVERING'
        else:
            check_queue(payload)
        return elapsed

    async def run():
        from contextlib import AsyncExitStack
        async with AsyncExitStack() as stack:
            clients = [await stack.enter_async_context(httpx.AsyncClient(
                transport=httpx.ASGITransport(app=main.app), base_url='http://localhost',
                cookies={main.CONSOLE_SESSION_COOKIE: name})) for name in names]
            times = []
            for _ in range(5):
                times.extend(await asyncio.gather(*(read(client) for client in clients)))
            return sorted(times)

    event.listen(engine, 'before_cursor_execute', capture)
    try:
        times = asyncio.run(run())
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    forbidden = ('sources', 'objects', 'transfer_queue_items', 'incremental_discovery_items', 'wave_creation_configurations')
    assert not [q for q in queries if any(f'{op} {table} ' in q for op in ('from', 'join') for table in forbidden)]
    assert sum('from runtime_lane_measurements ' in q for q in queries) == 40 * sample_reads
    print(f'Queue HTTP ASGI + Express: P95={times[37]:.2f}ms, {len(queries)/40} comandos/leitura')
    assert times[37] < 500


def test_global_queue_membership_without_source_scan(fixture):
    engine, _, project, source = fixture
    barrier = rm.membership
    with engine.connect() as connection:
        tenant = rm.state(connection)['tenant_id']
        def blocked():
            return barrier.panel_blocked(connection, tenant, 'transfer-queue', 0)
        assert not blocked()
        connection.execute(barrier.pending.insert().values(tenant_id='other', entity_id=1,
            source_id=source, queued_at=rm.now()))
        assert not blocked()
        connection.execute(barrier.pending.insert().values(tenant_id=tenant, entity_id=2,
            source_id=source+999, queued_at=rm.now()))
        assert blocked()
        assert not barrier.panel_blocked(connection, tenant, 'transfer-queue', project)
        connection.execute(barrier.pending.delete().where(barrier.pending.c.tenant_id == tenant))
        connection.execute(barrier.checkpoint.update().where(
            barrier.checkpoint.c.tenant_id == tenant).values(ready=False))
        assert blocked()
