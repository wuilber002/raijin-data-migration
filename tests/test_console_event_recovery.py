"""Recent-event replay is durable, budgeted, compensable and message-free."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_facts as facts
from app import console_event_statistics as stats, console_event_recovery as recovery
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_models_postgres import postgres
from test_console_read_scope import pilot


def wave(session, source, name="event-wave"):
    item = main.Wave(source_id=source, name=name, status="RESTORING", max_bytes=1000, restore_days=3, restore_tier="BULK")
    session.add(item); session.flush()
    return item.id


def count(engine):
    with engine.connect() as connection:
        raw = connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.scope_type == "global",
            rm.cells.c.scope_id == 0, rm.cells.c.dimension == "event-window"))
    return json.loads(raw).get("events_failures_24h", 0) if raw else 0


def signals(engine):
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        return stats.values(view)


def test_recovery_and_deleting_the_latest_task_compensate_global_events_without_copying_messages(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="SUBMIT_BATCH_RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add(main.Event(wave_id=identity, source_id=None, kind="SUBMIT_BATCH_RESTORE_FAILED",
            message="secret-provider-evidence", created_at=at-timedelta(hours=1)))
        session.commit()
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 1
    with factory() as session:
        retry = main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at-timedelta(minutes=5))
        session.add(retry); session.commit(); retry_id = retry.id
    with pytest.raises(recovery.RecoveryPending):
        signals(engine)  # Do not publish against a known but unapplied task cutoff.
    rm.consume(engine, batch_size=4)
    with pytest.raises(recovery.RecoveryPending):
        signals(engine)
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 0
    with factory() as session:
        expected = main.observability(session=session)["events"]
        session.delete(session.get(main.Task, retry_id)); session.commit()
    assert expected["failures_last_24h"] == 0
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 1
    with factory() as session:
        assert signals(engine) == main.observability(session=session)["events"]
        session.get(main.Source, source).archived_at = at
        session.commit()
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 1  # Event history has no source-archive filter.
    with engine.connect() as connection:
        encoded = "".join(connection.scalars(select(rm.ledger.c.payload_json)))
    assert "secret-provider-evidence" not in encoded


def test_global_null_owner_events_and_retry_categories_expire_without_a_browser(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        session.add(main.Event(kind="TASK_FAILED", created_at=at-timedelta(hours=24), message="old"))
        session.add_all(main.Event(kind="TASK_RETRY_QUEUED", created_at=at-timedelta(hours=24),
            message=category+": secret-retry-body") for category in stats.CATEGORIES)
        session.commit()
    settle(engine)
    assert signals(engine) == {"failures_last_24h": 1,
        "retry_categories_last_24h": {category: 1 for category in stats.CATEGORIES}}
    at += timedelta(microseconds=1)
    settle(engine)
    assert signals(engine) == {"failures_last_24h": 0,
        "retry_categories_last_24h": {category: 0 for category in stats.CATEGORIES}}
    with engine.connect() as connection:
        assert connection.execute(select(facts.facts.c.entity_id).where(
            facts.facts.c.entity_type.in_(["event_clocks", "recent_failure_events"]))).first() is None
        assert connection.execute(select(rm.changes.c.entity_id)).first() is None
        assert "secret-retry-body" not in "".join(connection.scalars(select(rm.ledger.c.payload_json)))


def test_recovery_replay_uses_shared_budget_and_a_new_failure_resets_a_partial_recovery(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add_all(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(hours=1), message="failure")
            for _ in range(31))
        session.commit()
    settle(engine)
    assert count(engine) == 31
    with factory() as session:
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at))
        session.commit()
    for _ in range(5):
        result = rm.consume(engine, batch_size=4)
        assert result["processed"]+result["inventory_processed"] <= 4
    assert 0 < count(engine) < 31
    with pytest.raises(recovery.RecoveryPending):
        signals(engine)
    with factory() as session:
        session.add(main.Task(wave_id=identity, kind="TRANSFER_CONTINUOUS", state="FAILED", created_at=at+timedelta(seconds=1)))
        session.commit()
    for _ in range(300):
        result = rm.consume(engine, batch_size=4)
        assert result["processed"]+result["inventory_processed"] <= 4
        if not result["panels_pending"] and not result["facts_pending"]:
            break
    else:
        pytest.fail("Recent-event recovery replay did not converge")
    assert signals(engine)["failures_last_24h"] == 31
    with engine.connect() as connection:
        assert not recovery.pending(connection, rm.state(connection)["tenant_id"])


def test_recovery_jobs_yield_between_waves_even_with_a_frozen_clock(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identities = [wave(session, source, "fair-"+str(index)) for index in range(2)]
        for identity in identities:
            session.add(main.Task(wave_id=identity, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
            session.add_all(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(hours=1), message="failure")
                for _ in range(6))
        session.commit()
    settle(engine)
    with factory() as session:
        session.add_all(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at) for identity in identities)
        session.commit()
    rm.consume(engine, batch_size=4)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        # Directly exercise the shared lane's next bounded scheduling unit.
        assert recovery.advance(connection, tenant, at, 1) == 1
        cursors = dict(connection.execute(select(recovery.jobs.c.wave_id, recovery.jobs.c.cursor_id)).all())
    assert all(cursors[identity] > 0 for identity in identities)


def test_source_only_pilot_cannot_expose_an_incomplete_global_event_zero(pilot):
    engine, _factory, projects, _sources, _waves = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
        signals(engine)


def test_schema30_upgrade_enrols_event_codec_without_reading_history_on_startup(fixture):
    from app import console_flight_live_inputs, production_migrations as migrations
    engine, factory, _project, _source = fixture
    with factory() as session:
        session.add(main.Event(kind="TASK_FAILED", created_at=rm.now(), message="upgrade-private")); session.commit()
    settle(engine)
    with engine.begin() as connection:
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 33):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES(:v,:d,:c)"), {
                "v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == "events")):
            payload = {key: value for key, value in json.loads(raw).items() if not key.startswith("event_")}
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == "events", rm.ledger.c.entity_id == identity
                ).values(payload_json=rm.dumps(payload)))
        connection.execute(delete(rm.cells).where(rm.cells.c.scope_type == "global"))
        connection.execute(delete(facts.facts).where(facts.facts.c.entity_type.in_(["event_clocks", "recent_failure_events"])))
        recovery.metadata.drop_all(connection)
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        migrations.migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from events", "from tasks", "from objects", "from transfer_queue_items", "update events", "update tasks"))
    for _ in range(100):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"]+result["inventory_processed"] <= 3
        if not result["facts_pending"] and not result["panels_pending"]:
            break
    else:
        pytest.fail("Event codec upgrade did not converge")
    assert signals(engine)["failures_last_24h"] == 1


def test_recovery_task_and_failure_event_in_the_same_commit_wait_for_coherent_reapplication(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at))
        session.add(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(minutes=1), message="before-recovery"))
        session.commit()
    rm.consume(engine, batch_size=4)
    with pytest.raises(recovery.RecoveryPending):
        signals(engine)
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 0


def test_event_applied_before_its_recovery_task_cannot_expose_a_transient_failure_total(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(minutes=1), message="old"))
        session.flush()
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at))
        session.commit()
    # A tiny batch can split one producer commit. The event may be applied
    # while the later task's outbox record is still known but not consolidated.
    for _ in range(3):
        rm.consume(engine, batch_size=1)
        if count(engine):
            break
    assert count(engine) == 1
    with pytest.raises(recovery.RecoveryPending):
        signals(engine)
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 0


def test_event_deleted_after_enrolment_does_not_leave_a_pending_recovery_mark(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add_all(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(hours=1), message="old") for _ in range(3))
        session.commit()
    settle(engine)
    with factory() as session:
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at)); session.commit()
    rm.consume(engine, batch_size=4)
    with engine.connect() as connection:
        enrolled = connection.scalar(select(recovery.marks.c.event_id))
    assert enrolled is not None
    with factory() as session:
        session.delete(session.get(main.Event, enrolled)); session.commit()
    settle(engine)
    assert signals(engine)["failures_last_24h"] == 0
    with engine.connect() as connection:
        assert connection.execute(select(recovery.marks.c.event_id)).first() is None


def test_category_capture_reads_only_a_bounded_prefix_and_head_scheduling_uses_exists(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add(main.Event(kind="TASK_RETRY_QUEUED", created_at=at, message="TRANSFER_TRANSIENT:"+"private-large-body"*50000))
        session.add(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(hours=1), message="old"))
        session.commit()
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(" ".join(sql.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        settle(engine)
        with factory() as session:
            session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at)); session.commit()
        rm.consume(engine, batch_size=4)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    reads = [sql for sql in statements if "from events where id in" in sql]
    assert reads and all(f"substr(message,1,{stats.CATEGORY_PREFIX_LENGTH}) as message" in sql for sql in reads)
    lookups = [sql for sql in statements if sql.startswith("select recovery_candidates.wave_id")]
    assert lookups and all("exists" in sql and "distinct" not in sql and "count(" not in sql for sql in lookups)
    settle(engine)
    assert signals(engine)["retry_categories_last_24h"]["TRANSFER_TRANSIENT"] == 1


def test_pending_recovery_preserves_a_dependent_panel_and_last_ack_wakes_only_expected_preparation(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="RESTORE", state="FAILED", created_at=at-timedelta(hours=2)))
        session.add_all(main.Event(wave_id=identity, kind="TASK_FAILED", created_at=at-timedelta(hours=1), message="old") for _ in range(3))
        session.commit()
    settle(engine)
    rm.panels.configure_reader(engine, "operational-alerts", 0, promote=True)
    original = rm.panels.build_payload
    def dependent(session, family, identity):
        if family == "operational-alerts":
            stats.values(rm.panels.current(session))
        return original(session, family, identity)
    monkeypatch.setattr(rm.panels, "build_payload", dependent)
    with factory() as session:
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", created_at=at)); session.commit()
    rm.consume(engine, batch_size=4)
    with engine.begin() as connection:
        current = rm.state(connection)
        for _ in range(25):
            rm.panels.tick(connection, current, current["version"]+1)
        job = connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.family == "operational-alerts",
            facts.panel_jobs.c.scope_id == 0)).mappings().one()
        assert job["error_code"] == "EVENT_RECOVERY_PENDING" and job["attempts"] == 0
    with factory() as session:
        previous = main.operational_alerts(session=session)
    assert previous["tasks"]["failed"] == 1
    assert previous["read_model"]["availability"] == "STALE"
    assert "EVENT_RECOVERY_PENDING" in previous["read_model"]["reason_codes"]
    settle(engine)  # Clock remains frozen; final ack must wake the panel now.
    with factory() as session:
        current = main.operational_alerts(session=session)
    assert current["tasks"]["failed"] == 0
    assert current["read_model"]["availability"] == "AVAILABLE"


def test_postgres_late_older_task_and_crash_do_not_corrupt_event_recovery(postgres, monkeypatch):
    engine, at = postgres, rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE waves ADD COLUMN source_id BIGINT, ADD COLUMN status TEXT"))
        connection.execute(text("CREATE TABLE tasks(id BIGINT PRIMARY KEY,wave_id BIGINT,kind TEXT,state TEXT,attempts INTEGER,"
            "failure_count INTEGER,error TEXT,available_at TIMESTAMPTZ,lease_expires_at TIMESTAMPTZ,created_at TIMESTAMPTZ)"))
        connection.execute(text("CREATE TABLE events(id BIGINT PRIMARY KEY,source_id BIGINT,wave_id BIGINT,kind TEXT,created_at TIMESTAMPTZ,message TEXT)"))
        connection.execute(text("INSERT INTO sources(id) VALUES(1)"))
        connection.execute(text("INSERT INTO waves VALUES(10,1,'RESTORING')"))
        connection.execute(text("INSERT INTO tasks VALUES(100,10,'RESTORE','FAILED',1,3,'old',:at,NULL,:at)"),
            {"at": at-timedelta(hours=2)})
        connection.execute(text("INSERT INTO events VALUES(10,NULL,10,'TASK_FAILED',:at,'never-copy')"), {"at": at-timedelta(hours=1)})
        rm.install(connection, entities=("tasks", "waves", "events"))
    rm.start_bootstrap(engine); settle(engine)
    assert count(engine) == 1
    delayed = engine.connect(); transaction = delayed.begin()
    try:
        delayed.execute(text("INSERT INTO tasks VALUES(50,10,'RESTORE','READY',1,0,NULL,:at,NULL,:at)"), {"at": at})
        with engine.begin() as connection:
            connection.execute(text("INSERT INTO tasks VALUES(200,10,'POLL_RESTORE','READY',1,0,NULL,:at,NULL,:at)"),
                {"at": at-timedelta(minutes=30)})
        settle(engine)
        assert count(engine) == 0
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    settle(engine)
    assert count(engine) == 0
    with engine.begin() as connection:
        connection.execute(text("UPDATE tasks SET state='FAILED' WHERE id=200"))
    with monkeypatch.context() as patch:
        patch.setattr(rm, "_publish", lambda *_args, **_kw: (_ for _ in ()).throw(RuntimeError("event test crash")))
        with pytest.raises(RuntimeError, match="event test crash"):
            rm.consume(engine)
    assert count(engine) == 0
    with engine.connect() as connection:
        assert list(connection.scalars(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "tasks"))) == [200]
    settle(engine)
    assert count(engine) == 1
