"""Preserve complete operator signals while removing inventory work from GET."""

from datetime import timedelta
import json

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_facts as facts
from app import console_observability as observability, console_restore_risk as risk
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_models_postgres import postgres
from test_console_read_scope import pilot
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def freeze(monkeypatch):
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    return at


def wave(session, source, name="temporary", **values):
    result = main.Wave(source_id=source, name=name, status="RESTORING", max_bytes=10**12,
        restore_tier="BULK", restore_days=3)
    for key, value in values.items():
        setattr(result, key, value)
    session.add(result); session.flush()
    return result


def compare(engine, factory, at):
    with factory() as session:
        expected = main.observability(session=session)
        expected.pop("disk")
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(" ".join(sql.lower().split()))
    with engine.begin() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        event.listen(connection, "before_cursor_execute", capture)
        try:
            with rm.panels.at_time(at):
                actual = observability.build(view)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
    assert jsonable_encoder(actual) == jsonable_encoder(expected)
    forbidden = ("from objects", "join objects", "from transfer_queue_items", "join transfer_queue_items",
        "from tasks", "join tasks", "from events", "join events")
    assert not [sql for sql in queries if any(marker in sql for marker in forbidden)]
    return actual


def test_completed_submission_requests_private_turn_once(fixture, monkeypatch):
    from app import express_operational
    engine, factory, _, source = fixture
    turns = []
    monkeypatch.setattr(express_operational, 'publish',
                        lambda c, control, version, stamp: turns.append(version) or False)
    with factory.begin() as db:
        task = main.Task(wave_id=wave(db, source).id, kind='SUBMIT_BATCH_RESTORE', state='RUNNING')
        db.add(task)
        db.flush()
        identity = task.id
    settle(engine)
    assert not turns
    with factory.begin() as db:
        db.get(main.Task, identity).state = 'SUCCEEDED'
    settle(engine)
    assert len(turns) == 1
    with factory.begin() as db:
        db.get(main.Task, identity).attempts = 2
    settle(engine)
    assert len(turns) == 1


def test_operational_publication_without_ui(fixture, monkeypatch):
    from app import express_operational, express_priority, restore_slack
    engine, *_ = fixture
    stamp = freeze(monkeypatch)
    monkeypatch.setattr(express_priority, 'protect_restores', lambda _: True)
    monkeypatch.setattr(observability, 'build', lambda view: pytest.fail('UI coupled'))
    with engine.begin() as c:
        current = rm.state(c)
        version = current['version'] + 1
        assert express_operational.publish(c, current, version, stamp)
        assert c.scalar(select(rm.snapshots.c.version).where(
            rm.snapshots.c.scope_type == restore_slack.SCOPE)) == version


@pytest.mark.parametrize('phase', ['prepare', 'publish'])
def test_express_failure_does_not_block_public_snapshot(fixture, monkeypatch, phase, caplog):
    from app import restore_slack
    engine, factory, project, source = fixture
    freeze(monkeypatch)
    with engine.connect() as c:
        saved = rm.read_snapshot(c, restore_slack.SCOPE, 0)
        before = rm.read_snapshot(c, 'ui/observability', 0)
    original = rm._store
    def broken_prepare(*args):
        raise ValueError('sensitive input')
    def broken_store(connection, control, scope, *args, **kwargs):
        original(connection, control, scope, *args, **kwargs)
        if scope == restore_slack.SCOPE:
            connection.execute(text('SELECT * FROM nonexistent_express_test_table'))
    if phase == 'prepare':
        monkeypatch.setattr(restore_slack, 'prepare', broken_prepare)
    else:
        monkeypatch.setattr(rm, '_store', broken_store)
    with factory.begin() as session:
        active = wave(session, source)
        session.add(main.Task(wave_id=active.id, kind='TRANSFER_CONTINUOUS', state='FAILED',
                              failure_count=1, error='test', created_at=rm.now()))
    settle(engine)
    assert 'Express observation failed: ' + phase in caplog.text
    assert 'sensitive input' not in caplog.text
    with engine.connect() as c:
        public = rm.read_snapshot(c, 'ui/observability', 0)
        assert public['payload']['tasks']['failed'] == before['payload']['tasks']['failed'] + 1
        assert rm.read_snapshot(c, restore_slack.SCOPE, 0)['payload'] == saved['payload']


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_express_pending_volume_ignores_reapproval_without_erasing_expiry(request, backend, monkeypatch):
    from app import restore_slack

    engine, factory, _, source = request.getfixturevalue(backend)
    at = freeze(monkeypatch)
    with factory.begin() as session:
        blocked = wave(session, source, name='blocked', status='RESTORE_REAPPROVAL_REQUIRED',
                       restore_reapproval_required=True)
        active = wave(session, source, name='active')
        for owner, state, size, expiry, request_hours, tier in (
            (blocked, 'RESTORE_REQUESTED', 700, None, 1, 'DEEP_ARCHIVE'),
            (blocked, 'RESTORED', 200, at+timedelta(hours=2), 1, 'DEEP_ARCHIVE'),
            (active, 'RESTORING', 100, None, 1, 'DEEP_ARCHIVE'),
            (active, 'TRANSFERRED', 50, at-timedelta(hours=10), 96, 'DEEP_ARCHIVE'),
            (active, 'RESTORING', 400, at+timedelta(hours=8), 90, 'INTELLIGENT_TIERING'),
        ):
            session.add(main.ObjectRecord(source_id=source, wave_id=owner.id, object_key=str(size),
                storage_class=tier, state=state, size_bytes=size,
                restore_requested_at=at-timedelta(hours=request_hours), restore_expires_at=expiry))
    settle(engine)
    with engine.connect() as conn:
        point = rm.read_snapshot(conn, restore_slack.SCOPE, 0)['payload']
        assert point['pending_restore_bytes'] == 100
        assert point['reason'] != 'PENDING_RESTORE_UNCERTAIN'
        # Forecast conservatively groups observed expiry at wave level.
        assert sorted(row['remaining_bytes'] for row in point['windows']) == [100, 200, 400]
        pending, = (row for row in point['windows'] if row['pending_restore_bytes'])
        assert risk.timestamp(pending['expires_at']) == at+timedelta(days=3, hours=-1)


def test_postgres_express_observer_cost_and_recovery(pipeline_postgres, monkeypatch, record_property):
    from time import perf_counter
    from app import restore_slack
    engine, factory, _, source = pipeline_postgres
    at = freeze(monkeypatch)
    with factory.begin() as session:
        for seconds in (0, 15, 30):
            session.add(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=seconds),
                                                     aggregate_mbps=800, active_workers=6))
        for i in range(16):
            active = wave(session, source, name=f'pending-{i}')
            session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key=str(i),
                storage_class='DEEP_ARCHIVE', state='RESTORING', size_bytes=50_000_000_000,
                restore_requested_at=at-timedelta(hours=10)))
            session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key=f'tiering-{i}',
                storage_class='INTELLIGENT_TIERING', state='RESTORING', size_bytes=50_000_000_000,
                restore_requested_at=at-timedelta(days=4)))
    settle(engine)
    with engine.begin() as c:
        control = rm.state(c)
        saved = rm.read_snapshot(c, restore_slack.SCOPE, 0)['payload']
        assert saved['healthy_samples'] == 1
        session_time = at+timedelta(seconds=15)
        # Historical cells dominate the real projection even with few live waves.
        c.execute(text("""INSERT INTO console_read_cells
            (tenant_id, scope_type, scope_id, dimension, metrics_json)
            SELECT :tenant, 'wave', n, 'all:TRANSFERRED:STANDARD', '{}'
            FROM generate_series(1000001,1100000) n"""), dict(tenant=control['tenant_id']))
        c.execute(text("ANALYZE console_read_cells"))
        c.execute(main.RuntimeLaneMeasurement.__table__.insert().values(
            observed_at=session_time, aggregate_mbps=800, active_workers=6))
        timings = []
        with rm.panels.building(c, control['tenant_id']) as view:
            forecast = risk.forecast(view, session_time)
            for _ in range(40):
                budget = None
                start = perf_counter()
                with restore_slack.isolated(c, 'prepare'):
                    budget = restore_slack.prepare(view, forecast, session_time, control['generation'])
                timings.append((perf_counter()-start)*1000)
                assert budget is not None
                assert budget['pending_restore_bytes'] == 800_000_000_000
                pending, = budget['windows']
                assert pending['expires_at'] == at + timedelta(days=3, hours=-10)
                assert restore_slack.simulate(budget, 50_000_000_000, session_time) == 'WOULD_FIT'
        p95 = sorted(timings)[37]
        record_property('express_prepare_ms_p95', p95)
        print(f'Express prepare P95: {p95:.2f} ms')


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_express_active_multipart_is_counted_once(request, backend, monkeypatch):
    from app import restore_slack
    engine, factory, project, source = request.getfixturevalue(backend)
    at = freeze(monkeypatch)
    with factory.begin() as session:
        active = wave(session, source)
        batch = main.TransferDispatchBatch(source_id=source, wave_id=active.id)
        session.add(batch)
        session.flush()
        batch_id = batch.id
        for tier, size in [('STANDARD', 100), ('GLACIER', 200)]:
            expiry = at+timedelta(hours=2) if tier == 'GLACIER' else None
            obj = main.ObjectRecord(source_id=source, wave_id=active.id, object_key=tier,
                storage_class=tier, state='TRANSFERRING', size_bytes=size,
                transfer_progress_bytes=30, restore_expires_at=expiry, multipart_upload_id='active')
            session.add(obj)
            session.flush()
            if tier == 'STANDARD':
                charge = dict(batch_id=batch_id, source_id=source, wave_id=active.id,
                              object_id=obj.id, size_bytes=size, remaining_bytes=70)
            session.add(main.TransferQueueItem(source_id=source, project_id=project, wave_id=active.id,
                dispatch_batch_id=batch_id,
                object_id=obj.id, size_bytes=size, state='LEASED', available_at=at,
                restore_expires_at=expiry, priority_score=10, priority_band='NORMAL',
                lease_expires_at=at+timedelta(minutes=5)))
    settle(engine)
    with engine.connect() as c:
        budget = rm.read_snapshot(c, restore_slack.SCOPE, 0)['payload']
    assert budget['occupancy'] == dict(leased_objects=2, multipart_objects=2, additional_bytes=70,
        batches={'1': batch_id, '2': batch_id}, standard_charges={'1': charge})
    assert budget['windows'][0]['cumulative_bytes'] == 170


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_express_pending_restore_moves_once_to_observed_expiry(request, backend, monkeypatch):
    from app import restore_slack
    engine, factory, _, source = request.getfixturevalue(backend)
    at = freeze(monkeypatch)
    with factory.begin() as session:
        active = wave(session, source)
        other = wave(session, source, name='other')
        unrelated = main.ObjectRecord(source_id=source, wave_id=other.id,
            object_key='unrelated', storage_class='STANDARD', size_bytes=99, state='RESTORED')
        sibling = main.ObjectRecord(source_id=source, wave_id=active.id,
            object_key='sibling', storage_class='STANDARD', size_bytes=99, state='RESTORED',
            transfer_progress_bytes=0)
        session.add(sibling)
        session.add(unrelated)
        submission = main.Task(wave_id=active.id, kind='SUBMIT_BATCH_RESTORE', state='SUCCEEDED')
        session.add(submission)
        obj = main.ObjectRecord(source_id=source, wave_id=active.id, object_key='archive',
            storage_class='DEEP_ARCHIVE', state='RESTORING', size_bytes=100,
            restore_requested_at=at-timedelta(hours=10))
        session.add(obj)
        session.flush()
        identity = obj.id
    def budget():
        settle(engine)
        with engine.connect() as c:
            return rm.read_snapshot(c, restore_slack.SCOPE, 0)['payload']
    initial = budget()
    assert initial['observed_submissions'] == [submission.id]
    with engine.connect() as c, c.begin() as transaction:
        tenant = rm.state(c)['tenant_id']
        update_sibling = main.ObjectRecord.__table__.update().where(main.ObjectRecord.id == sibling.id)
        c.execute(update_sibling.values(state='TRANSFERRING', transfer_progress_bytes=12))
        with rm.panels.building(c, tenant) as view:
            assert restore_slack.observed_submissions(view) == [submission.id]
        c.execute(update_sibling.values(storage_class='DEEP_ARCHIVE'))
        with rm.panels.building(c, tenant) as view:
            assert restore_slack.observed_submissions(view) == []
        transaction.rollback()
    with engine.connect() as c, c.begin() as transaction:
        tenant = rm.state(c)['tenant_id']
        c.execute(rm.membership.pending.insert().values(tenant_id=tenant, entity_id=99999,
            source_id=12345, previous_source_id=23456, queued_at=at))
        affected = set()
        assert not rm.membership.blocked(c, tenant, {source, 12345, 23456}, affected=affected)
        assert affected == {12345, 23456}
        assert rm.membership.blocked(c, tenant, {12345})
        with rm.panels.building(c, tenant) as view:
            assert restore_slack.observed_submissions(view) == [submission.id]
        c.execute(rm.membership.pending.update().values(source_id=None))
        assert rm.membership.blocked(c, tenant, {source}, affected=set())
        transaction.rollback()
    # A change elsewhere in the same source cannot starve this wave. A
    # reassignment out of it still requires capture of the old contribution.
    with engine.connect() as c, c.begin() as transaction:
        tenant = rm.state(c)['tenant_id']
        c.execute(main.ObjectRecord.__table__.update().where(main.ObjectRecord.id == unrelated.id)
                  .values(transfer_progress_bytes=42))
        with rm.panels.building(c, tenant) as view:
            assert restore_slack.observed_submissions(view) == [submission.id]
        c.execute(main.ObjectRecord.__table__.update().where(main.ObjectRecord.id == identity)
                  .values(wave_id=None))
        with rm.panels.building(c, tenant) as view:
            assert restore_slack.observed_submissions(view) == []
        transaction.rollback()
    assert initial['pending_restore_bytes'] == 100
    assert facts.timestamp(initial['windows'][0]['expires_at']) == at+timedelta(hours=62)
    from app.aws_restore_semantics import s3_restore_expiry
    estimate = s3_restore_expiry(at-timedelta(hours=10)+timedelta(hours=48), 3)
    assert facts.timestamp(initial['windows'][0]['estimated_pending_expiry_at']) == estimate
    with factory.begin() as session:
        session.get(main.ObjectRecord, identity).restore_requested_at = None
    missing = budget()
    assert missing['reason'] == 'PENDING_RESTORE_UNCERTAIN'
    assert missing['pending_uncertainty'] == 'MISSING_REQUEST_TIME'
    assert missing['free_mbps'] == 0
    with factory.begin() as session:
        session.get(main.ObjectRecord, identity).restore_requested_at = at-timedelta(hours=10)
    recovered = budget()
    assert recovered['pending_restore_bytes'] == 100
    assert 'pending_uncertainty' not in recovered
    assert facts.timestamp(recovered['windows'][0]['expires_at']) == at+timedelta(hours=62)
    with factory.begin() as session:
        session.get(main.ObjectRecord, identity).restore_expires_at = at+timedelta(hours=70)
    ambiguous = budget()
    assert ambiguous['reason'] == 'PENDING_RESTORE_UNCERTAIN'
    assert ambiguous['pending_uncertainty'] == 'OVERLAPPING_EXPIRY'
    assert ambiguous['free_mbps'] == 0
    with factory.begin() as session:
        obj = session.get(main.ObjectRecord, identity)
        obj.state = 'RESTORED'
        obj.restored_at = at
        polled = session.get(main.Wave, obj.wave_id)
        polled.batch_job_id = 'issued-before-capture'
        polled.status = 'TRANSFER_DRAINING'
    final = budget()
    assert final['observed_submissions'] == [submission.id]
    assert final['pending_restore_bytes'] == 0
    assert len(final['windows']) == 1 and final['windows'][0]['remaining_bytes'] == 100
    assert facts.timestamp(final['windows'][0]['expires_at']) == at+timedelta(hours=70)
    assert 'estimated_pending_expiry_at' not in final['windows'][0]
    with factory.begin() as session:
        obj = session.get(main.ObjectRecord, identity)
        obj.state = 'TRANSFERRING'
        obj.transfer_progress_bytes = 20
    settle(engine)
    with engine.begin() as c:
        tenant = rm.state(c)['tenant_id']
        change = main.ObjectRecord.__table__.update().where(main.ObjectRecord.id == identity)
        for values, expected in [
                (dict(transfer_progress_bytes=40), [submission.id]),
                (dict(state='RESTORED', transfer_progress_bytes=40), [submission.id]),
                (dict(state='RESTORED', transfer_progress_bytes=10), []),
                (dict(state='TRANSFERRING', transfer_progress_bytes=40), [submission.id]),
                (dict(transfer_progress_bytes=10), []),
                (dict(transfer_progress_bytes=50, restore_expires_at=at+timedelta(hours=40)), [])]:
            c.execute(change.values(**values))
            with rm.panels.building(c, tenant) as view:
                assert restore_slack.observed_submissions(view) == expected


def test_full_dto_matches_legacy_failures_activity_forecast_and_deadlines(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        active = wave(session, source)
        scheduled = wave(session, source, "missed", status="RESTORE_SCHEDULED",
            restore_submission_deadline_at=at-timedelta(minutes=3))
        hidden = wave(session, source, "blocked", status="RESTORE_SCHEDULED",
            restore_submission_deadline_at=at-timedelta(minutes=5))
        session.add_all([
            main.Task(wave_id=active.id, kind="TRANSFER_CONTINUOUS", state="FAILED", failure_count=4,
                error="failure", created_at=at-timedelta(minutes=1)),
            main.Task(wave_id=scheduled.id, kind="POLL_RESTORE", state="RUNNING", lease_expires_at=at-timedelta(seconds=1)),
            # Any pending submit suppresses a missed deadline, not merely the latest task.
            main.Task(wave_id=hidden.id, kind="SUBMIT_BATCH_RESTORE", state="READY"),
            main.Task(wave_id=hidden.id, kind="POLL_RESTORE", state="SUCCEEDED"),
            main.Event(wave_id=active.id, kind="TRANSFER_FAILED", message="failed", created_at=at),
            main.Event(wave_id=active.id, kind="TASK_RETRY_QUEUED", message="TRANSFER_TRANSIENT: retry", created_at=at),
            main.ObjectRecord(source_id=source, wave_id=active.id, object_key="stalled", size_bytes=10**9,
                storage_class="GLACIER", state="TRANSFERRING", transfer_progress_bytes=10**6,
                transfer_progress_at=at-timedelta(minutes=11), multipart_upload_id="", restore_expires_at=at+timedelta(minutes=15)),
            main.ObjectRecord(source_id=source, wave_id=active.id, object_key="live", size_bytes=10**9,
                storage_class="GLACIER", state="TRANSFERRING", transfer_progress_bytes=10**6,
                transfer_progress_at=at, transfer_rate_mbps=20, restore_expires_at=at+timedelta(hours=2)),
        ])
        session.commit()
    settle(engine)
    data = compare(engine, factory, at)
    assert data["tasks"] == {"failed": 1, "retrying": 0, "repeated_failures": 1, "stale_leases": 1}
    assert data["transfers"] == {"active_multipart_checkpoints": 1, "stalled": 1}  # No transfer lease needed.
    assert data["events"]["failures_last_24h"] == 1
    assert data["planning"]["restore_submission_deadline_missed"] == 1
    assert data["restore_expiry"]["at_risk"] == 1
    assert data["planning"]["global_lane_forecast"]["rate_mbps"] == 20
    from app import restore_slack
    with engine.connect() as connection:
        budget = rm.read_snapshot(connection, restore_slack.SCOPE, 0)['payload']
    assert budget['mode'] == 'OBSERVE' and budget['free_mbps'] == 0
    assert budget['windows'][0]['cumulative_bytes'] == 1_998_000_000


def test_forecast_preserves_cross_ownership_raw_expiry_and_wave_level_checkpoint_clamp(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        archived = main.Source(name="archived", s3_bucket="other", destination_bucket="other", aws_region="sa-east-1", archived_at=at)
        session.add(archived); session.flush()
        visible = wave(session, source)
        ignored = wave(session, archived.id, "archived-wave")
        session.add_all([
            main.ObjectRecord(source_id=archived.id, wave_id=visible.id, object_key="cross-archive", size_bytes=100,
                storage_class="GLACIER", state="PRESENT_IN_DESTINATION", transfer_progress_bytes=150,
                restore_expires_at=at+timedelta(hours=3)),
            main.ObjectRecord(source_id=source, wave_id=visible.id, object_key="unrequested", size_bytes=200,
                storage_class="GLACIER", state="RESTORED", restore_expires_at=at+timedelta(hours=2)),
            main.ObjectRecord(source_id=source, wave_id=visible.id, object_key="zero-earliest", size_bytes=0,
                storage_class="GLACIER", state="RESTORED", restore_expires_at=at-timedelta(seconds=1)),
            main.ObjectRecord(source_id=source, wave_id=ignored.id, object_key="rate-with-no-visible-wave", size_bytes=900,
                storage_class="GLACIER", state="TRANSFERRING", transfer_progress_at=at, transfer_rate_mbps=5,
                restore_expires_at=at+timedelta(hours=2)),
        ])
        session.commit()
    settle(engine)
    data = compare(engine, factory, at)
    assert data["planning"]["global_lane_forecast"] == {"rate_mbps": 5, "basis": "ACTIVE_AGGREGATE_SNAPSHOT", "total_remaining_bytes": 150}
    # An empty expired bucket must not charge later bytes to the expired deadline.
    assert data["restore_expiry"]["at_risk"] == 0


@pytest.mark.parametrize('live_rate', [0, 2500])
def test_unlimited_forecast_projection_matches_legacy_and_remains_read_only(fixture, monkeypatch, live_rate):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        session.get(main.RuntimeSettings, 1).max_throughput_mbps = 0
        active = wave(session, source)
        session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key='uncapped',
            size_bytes=1_000_000_000, state='TRANSFERRING', transfer_rate_mbps=live_rate,
            transfer_progress_at=at, restore_expires_at=at+timedelta(hours=2)))
        session.commit()
    settle(engine)
    result = compare(engine, factory, at)
    forecast = result['planning']['global_lane_forecast']
    assert forecast['rate_mbps'] == (live_rate or 1100)
    assert forecast['basis'] == ('ACTIVE_AGGREGATE_SNAPSHOT' if live_rate else 'UNCAPPED_COLD_START_ESTIMATE')


def test_clock_transitions_at_handoff_expiry_and_strict_submission_deadline_without_browser(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        session.get(main.RuntimeSettings, 1).max_throughput_mbps = 8
        active = wave(session, source)
        scheduled = wave(session, source, "future-deadline", status="RESTORE_SCHEDULED", restore_submission_deadline_at=at+timedelta(seconds=2))
        session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key="risk-clock", size_bytes=900_000_000,
            storage_class="GLACIER", state="RESTORED", restore_expires_at=at+timedelta(hours=2)))
        session.commit()
        active_id = active.id
    settle(engine)
    def read():
        with engine.connect() as connection:
            return rm.published_payload(connection, "ui/observability", 0)
    assert read()["restore_expiry"]["at_risk"] == 0
    at += timedelta(seconds=2)
    settle(engine)
    assert read()["planning"]["restore_submission_deadline_missed"] == 0
    at += timedelta(microseconds=1)
    settle(engine)
    assert read()["planning"]["restore_submission_deadline_missed"] == 1
    at += timedelta(minutes=45)-timedelta(seconds=2, microseconds=1)
    settle(engine)
    assert read()["restore_expiry"]["waves"][0]["severity"] == "AT_RISK"
    at += timedelta(minutes=75)
    settle(engine)
    assert read()["restore_expiry"]["waves"][0]["severity"] == "EXPIRED"
    with factory() as session:
        record = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "risk-clock"))
        record.state, record.transferred_at = "TRANSFERRED", at
        session.commit()
    settle(engine)
    assert read()["restore_expiry"]["at_risk"] == 0
    with engine.connect() as connection:
        assert connection.execute(select(facts.facts).where(facts.facts.c.entity_type == risk.RISK_CLOCK,
            facts.facts.c.entity_id == active_id)).first() is None


def test_forecast_due_clock_is_one_shot_even_while_panel_cannot_rebuild(fixture):
    engine, _factory, _project, source = fixture
    at = rm.now()
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        facts.sync(connection, tenant, {(risk.RISK_CLOCK, 987): {"s": source, "w": 987,
            "fact_expires_at": at.isoformat(), "expiry_accounted": False}})
        assert facts.expire_due(connection, tenant, at, 10) == 1
        assert facts.expire_due(connection, tenant, at, 10) == 0
        assert connection.execute(select(rm.changes.c.entity_type).where(rm.changes.c.entity_id == 987)).scalar_one() == "waves"


def test_promoted_read_uses_only_snapshot_and_live_disk_and_missing_is_not_zero(fixture):
    engine, factory, _project, _source = fixture
    assert rm.panels.configure_reader(engine, "observability", 0, promote=True)["matches"]
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(" ".join(sql.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            data = main.observability(session=session)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert data["disk"]["free_bytes"] > 0
    assert data["read_model"]["availability"] == "AVAILABLE"
    assert not [sql for sql in queries if any(marker in sql for marker in (
        "from objects", "join objects", "from tasks", "join tasks", "from events", "join events",
        "from transfer_queue_items", "from console_read_cells", "count(", "sum(", "max("))]
    assert not any(sql.startswith(("insert", "update", "delete")) for sql in queries)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/observability"))
    with factory() as session, pytest.raises(HTTPException) as missing:
        main.observability(session=session)
    assert missing.value.status_code == 503


def test_same_signal_values_do_not_republish_for_generation_time_alone(fixture, monkeypatch):
    engine, _factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with engine.connect() as connection:
        before = rm.read_snapshot(connection, "ui/observability", 0)
    at += timedelta(seconds=1)
    with engine.begin() as connection:
        rm.panels.publish(connection, rm.state(connection), {("source", source)}, 999, families={"observability"})
    settle(engine)
    with engine.connect() as connection:
        after = rm.read_snapshot(connection, "ui/observability", 0)
    assert (before["version"], before["computed_at"], before["payload"]) == (after["version"], after["computed_at"], after["payload"])


def test_forecast_does_not_use_persisted_adapter_for_operational_preflight(fixture, monkeypatch):
    _engine, factory, _project, _source = fixture
    monkeypatch.setattr(risk, "forecast", lambda *_a, **_kw: pytest.fail("Operational caller used display projection"))
    with factory() as session:
        assert main.global_continuous_lane_forecast(session)["total_remaining_bytes"] == 0


def test_saturation_refuses_truncated_forecast(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    rm.panels.configure_reader(engine, "observability", 0, promote=True)
    at = freeze(monkeypatch)
    monkeypatch.setattr(risk, "WAVE_LIMIT", 1)
    with factory() as session:
        for index in range(2):
            active = wave(session, source, "risk-"+str(index))
            session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key="risk-"+str(index), size_bytes=100,
                storage_class="GLACIER", state="RESTORED", restore_expires_at=at+timedelta(hours=2)))
        session.commit()
    # Apply object evidence directly in a large bounded tick; panel errors do
    # not erase the earlier complete snapshot.
    for _ in range(20):
        rm.consume(engine, batch_size=100)
    with factory() as session:
        info = main.observability(session=session)
        assert info["read_model"]["availability"] == "STALE"
        assert "PANEL_BUILD_ERROR" in info["read_model"]["reason_codes"]
        assert info["planning"]["global_lane_forecast"]["total_remaining_bytes"] == 0
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        with pytest.raises(rm.ProjectionUnavailable, match="Muitas waves"):
            risk.forecast(view, at)


def test_archive_masks_actionable_work_but_not_global_historical_events(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        active = wave(session, source)
        session.add_all([
            main.Task(wave_id=active.id, kind="TRANSFER_CONTINUOUS", state="FAILED", failure_count=4,
                error="failure", created_at=at-timedelta(hours=2)),
            main.Event(wave_id=active.id, kind="TASK_FAILED", message="historical", created_at=at-timedelta(hours=1)),
            main.ObjectRecord(source_id=source, wave_id=active.id, object_key="archive-work", size_bytes=10**9,
                storage_class="GLACIER", state="TRANSFERRING", multipart_upload_id="known",
                transfer_progress_at=at-timedelta(minutes=11), restore_expires_at=at+timedelta(minutes=1)),
        ])
        session.commit()
    settle(engine)
    assert compare(engine, factory, at)["tasks"]["failed"] == 1
    with factory() as session:
        session.get(main.Source, source).archived_at = at
        session.commit()
    settle(engine)
    data = compare(engine, factory, at)
    assert not any(data["tasks"].values())
    assert not any(data["transfers"].values())
    assert data["events"]["failures_last_24h"] == 1
    assert data["restore_expiry"]["at_risk"] == 0


def test_task_recovery_pending_keeps_previous_complete_observability(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        active = wave(session, source)
        session.add(main.Task(wave_id=active.id, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add_all(main.Event(wave_id=active.id, kind="TASK_FAILED", message="before-recovery", created_at=at-timedelta(hours=1))
            for _ in range(12))
        session.commit()
        identity = active.id
    settle(engine)
    rm.panels.configure_reader(engine, "observability", 0, promote=True)
    with factory() as session:
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at)); session.commit()
    for _ in range(3):
        with factory() as session:
            previous = main.observability(session=session)
        assert previous["events"]["failures_last_24h"] == 12
        assert previous["tasks"]["failed"] == 1
        assert previous["read_model"]["availability"] == "STALE"
        assert "EVENT_RECOVERY_PENDING" in previous["read_model"]["reason_codes"]
        rm.consume(engine, batch_size=2)
    settle(engine)
    with factory() as session:
        current = main.observability(session=session)
    assert current["events"]["failures_last_24h"] == 0
    assert current["tasks"]["failed"] == 0
    assert current["read_model"]["availability"] == "AVAILABLE"


def test_global_observability_cannot_promote_a_source_only_capture(pilot):
    engine, _factory, projects, _sources, _waves = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
        rm.panels.configure_reader(engine, "observability", 0, promote=True)


def test_membership_changes_hold_the_last_complete_global_forecast(fixture):
    engine, factory, _project, source = fixture
    rm.panels.configure_reader(engine, "observability", 0, promote=True)
    with factory() as session:
        active = wave(session, source)
        session.add_all(main.ObjectRecord(source_id=source, wave_id=active.id, object_key="member-"+str(index), size_bytes=100,
            storage_class="GLACIER", state="RESTORED", restore_expires_at=rm.now()+timedelta(hours=2)) for index in range(20))
        session.commit()
    for _ in range(3):
        rm.consume(engine, batch_size=2)
    with factory() as session:
        previous = main.observability(session=session)
    assert previous["read_model"]["availability"] == "STALE"
    assert "MEMBERSHIP_CHANGES_PENDING" in previous["read_model"]["reason_codes"]
    assert previous["planning"]["global_lane_forecast"]["total_remaining_bytes"] == 0
    settle(engine)
    with factory() as session:
        current = main.observability(session=session)
    assert current["planning"]["global_lane_forecast"]["total_remaining_bytes"] == 2000


def test_past_deadline_can_become_actionable_after_queued_submit_is_removed(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        active = wave(session, source, status="RESTORE_SCHEDULED", restore_submission_deadline_at=at-timedelta(minutes=1))
        task = main.Task(wave_id=active.id, kind="SUBMIT_BATCH_RESTORE", state="READY")
        session.add(task); session.commit(); task_id = task.id
    settle(engine)
    assert compare(engine, factory, at)["planning"]["restore_submission_deadline_missed"] == 0
    with factory() as session:
        session.delete(session.get(main.Task, task_id)); session.commit()
    settle(engine)
    assert compare(engine, factory, at)["planning"]["restore_submission_deadline_missed"] == 1


def test_expiry_edges_are_one_batched_query_of_indexed_seeks_not_a_query_per_wave(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        for index in range(8):
            active = wave(session, source, "edge-"+str(index))
            session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key="edge-"+str(index), size_bytes=100,
                storage_class="GLACIER", state="RESTORED", restore_expires_at=at+timedelta(hours=2)))
        session.commit()
    settle(engine)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(" ".join(sql.lower().split()))
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        event.listen(connection, "before_cursor_execute", capture)
        try:
            assert len(risk.forecast(view, at)["waves"]) == 8
        finally:
            event.remove(connection, "before_cursor_execute", capture)
    edges = [sql for sql in queries if "from console_read_facts" in sql]
    assert len(edges) == 1 and "limit" in edges[0] and "group by" not in edges[0]


def test_schema31_upgrade_replays_old_forecast_codecs_in_bounded_batches_not_startup(fixture, monkeypatch):
    from app import production_migrations as migrations
    engine, factory, _project, source = fixture
    at = freeze(monkeypatch)
    with factory() as session:
        active = wave(session, source)
        wave(session, source, "late", status="RESTORE_SCHEDULED", restore_submission_deadline_at=at-timedelta(minutes=1))
        session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key="old-codec", size_bytes=10**9,
            storage_class="GLACIER", state="RESTORED", restore_expires_at=at+timedelta(minutes=1)))
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        # This isolated historical schema predates the v148 live inputs.
        from app import console_flight_live_inputs
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 34):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES(:v,:d,:c)"), {
                "v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        for kind, identity, raw in connection.execute(select(rm.ledger.c.entity_type, rm.ledger.c.entity_id, rm.ledger.c.payload_json
                ).where(rm.ledger.c.entity_type.in_(["objects", "waves"]))):
            payload = {key: value for key, value in json.loads(raw).items() if not key.startswith("forecast_")
                and key not in {"deadline_version", "restore_submission_deadline"}}
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity
                ).values(payload_json=rm.dumps(payload)))
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension == "restore-risk"))
        connection.execute(delete(facts.facts).where(facts.facts.c.entity_type.in_([
            "restore_risk_objects", risk.RISK_CLOCK, risk.DEADLINE_CLOCK])))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/observability"))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from tasks", "from events", "from waves", "from transfer_queue_items"))
    for _ in range(150):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"]+result["inventory_processed"] <= 3
        if not result["facts_pending"] and not result["panels_pending"]:
            break
    else:
        pytest.fail("Forecast codec upgrade did not converge")
    data = compare(engine, factory, at)
    assert data["restore_expiry"]["at_risk"] == 1
    assert data["planning"]["restore_submission_deadline_missed"] == 1


def test_postgres_due_wave_aliases_coalesce_and_rollback_preserves_clock(postgres):
    at = rm.now()
    with postgres.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        facts.sync(connection, tenant, {(kind, 64): {"s": 34, "w": 64, "fact_expires_at": at.isoformat(), "expiry_accounted": False}
            for kind in (risk.RISK_CLOCK, risk.DEADLINE_CLOCK)})
    with postgres.connect() as connection:
        transaction = connection.begin()
        assert facts.expire_due(connection, tenant, at, 10) == 2
        assert list(connection.execute(select(rm.changes.c.entity_type, rm.changes.c.entity_id))) == [("waves", 64)]
        transaction.rollback()
    with postgres.begin() as connection:
        assert connection.execute(select(rm.changes)).first() is None
        assert facts.expire_due(connection, tenant, at, 10) == 2
        # The builder-owned boundary is acknowledged once, while the deadline
        # still belongs to the operational wave encoder and awaits its ack.
        assert facts.expire_due(connection, tenant, at, 10) == 1
        assert list(connection.execute(select(rm.changes.c.entity_type, rm.changes.c.entity_id))) == [("waves", 64)]


def test_postgres_forecast_uses_ordered_sparse_expiry_index_not_inventory(postgres):
    at = rm.now()
    with postgres.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(text("ALTER TABLE sources ADD COLUMN name TEXT, ADD COLUMN archived_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE waves ADD COLUMN name TEXT, ADD COLUMN source_id BIGINT"))
        connection.execute(text("INSERT INTO sources(id,name) VALUES(34,'source')"))
        connection.execute(text("INSERT INTO waves(id,name,source_id) VALUES(64,'wave',34)"))
        main.RuntimeSettings.__table__.create(connection)
        connection.execute(main.RuntimeSettings.__table__.insert().values(id=1, max_throughput_mbps=8))
        connection.execute(rm.cells.insert().values(tenant_id=tenant, scope_type="wave", scope_id=64,
            dimension="restore-risk", metrics_json=rm.dumps({"objects": 10000, "bytes": 10**9, "checkpoint_bytes": 0})))
        connection.execute(text("INSERT INTO console_read_facts "
            "(tenant_id,entity_type,entity_id,source_id,wave_id,attempted,pending,scheduled,expiry_accounted,expires_at) "
            "SELECT :tenant,'restore_risk_objects',number,34,64,false,false,false,true,:at+number*interval '1 second' "
            "FROM generate_series(1,10000) AS number"), {"tenant": tenant, "at": at+timedelta(hours=2)})
        connection.execute(text("ANALYZE console_read_facts"))
    queries = []
    def capture(_c, _cur, sql, params, *_args):
        if "console_read_facts.expires_at" in sql:
            queries.append((sql, params))
    with postgres.connect() as connection, rm.panels.building(connection, tenant) as view:
        event.listen(connection, "before_cursor_execute", capture)
        try:
            data = risk.forecast(view, at)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
        assert data["waves"][0]["expires_at"] == at+timedelta(hours=2, seconds=1)
        assert data["total_remaining_bytes"] == 10**9
        assert len(queries) == 1
        sql, params = queries[0]
        plan = "\n".join(connection.exec_driver_sql("EXPLAIN (COSTS OFF) "+sql, params).scalars())
        assert "ix_console_facts_wave_expires_at" in plan
        assert "Seq Scan on console_read_facts" not in plan and "Aggregate" not in plan
        assert "from objects" not in sql.lower() and "group by" not in sql.lower()
