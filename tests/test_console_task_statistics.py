"""Task alerts preserve legacy semantics without reading growing task history."""

from datetime import timedelta
import json

from fastapi import HTTPException
import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_task_statistics as tasks
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_models_postgres import postgres


def wave(session, source, name="task-wave", status="RESTORING"):
    item = main.Wave(source_id=source, name=name, status=status, max_bytes=1000, restore_days=3, restore_tier="BULK")
    session.add(item); session.flush()
    return item.id


def alerts(engine):
    with engine.connect() as connection:
        result = rm.published_payload(connection, "ui/operational-alerts", 0)
    result.pop("read_model")
    return result


def test_signals_match_legacy_ignore_archived_history_and_do_not_read_inventory_on_http(fixture, monkeypatch):
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    seed(factory, project, source, at)
    with factory() as session:
        polling, failed, completed, expired = [wave(session, source, name, status) for name, status in (
            ("polling", "RESTORING"), ("failed", "FAILED"), ("completed", "COMPLETED"), ("expired", "RESTORING"))]
        session.add_all([
            main.Task(wave_id=polling, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=3, error="historical"),
            main.Task(wave_id=polling, kind="POLL_RESTORE", state="READY", attempts=99, failure_count=0, error="waiting for AWS"),
            main.Task(wave_id=failed, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=3, error="secret-must-not-be-copied"),
            main.Task(wave_id=completed, kind="TRANSFER_CONTINUOUS", state="FAILED", failure_count=4, error="historical"),
            main.Task(wave_id=expired, kind="POLL_RESTORE", state="RUNNING", lease_expires_at=at-timedelta(minutes=1)),
        ])
        archived = main.Source(name="archived-task-source", s3_bucket="archived", aws_region="sa-east-1",
            destination_bucket="archived", migration_project_id=project, archived_at=at)
        session.add(archived); session.flush()
        hidden = wave(session, archived.id, "archived")
        session.add_all([main.Task(wave_id=hidden, kind="POLL_RESTORE", state="RUNNING", lease_expires_at=at-timedelta(minutes=1)),
            main.Task(wave_id=hidden, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=4, error="archived")])
        session.commit()
        expected = main.operational_alerts(session=session)
    settle(engine)
    assert alerts(engine) == expected == {"tasks": {"failed": 1, "stale_leases": 1}, "transfers": {"stalled": 1}}
    with engine.connect() as connection:
        serialized = "".join(connection.execute(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.entity_type.in_(["tasks", "task_heads"]))).scalars())
    assert "secret-must-not-be-copied" not in serialized
    assert rm.panels.configure_reader(engine, "operational-alerts", 0, promote=True)["matches"]
    sql = []
    def capture(_c, _cur, statement, *_args):
        sql.append(statement.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.operational_alerts(session=session)["tasks"] == expected["tasks"]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in statement for statement in sql for marker in (
        "from tasks", "join tasks", "from objects", "join objects", "from transfer_queue_items", "count(", "sum(", "max("))
    assert not rm.panels.valid_scope("operational-alerts", project)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/operational-alerts"))
    with factory() as session, pytest.raises(HTTPException) as missing:
        main.operational_alerts(session=session)
    assert missing.value.status_code == 503


def test_latest_task_heads_compensate_retries_deletion_and_terminal_wave_changes(fixture):
    engine, factory, _project, source = fixture
    with factory() as session:
        identity = wave(session, source)
        old = main.Task(wave_id=identity, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=3, error="old")
        new = main.Task(wave_id=identity, kind="POLL_RESTORE", state="READY", attempts=500, failure_count=5, error="poll")
        session.add_all([old, new]); session.commit()
        old_id, new_id = old.id, new.id
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 0
    with factory() as session:
        session.get(main.Task, old_id).failure_count = 9
        session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 0  # changing an older task must not replace the head
    with factory() as session:
        session.delete(session.get(main.Task, new_id)); session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 1
    with factory() as session:
        session.get(main.Wave, identity).status = "SUPERSEDED"; session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 0
    with factory() as session:
        session.get(main.Wave, identity).status = "RESTORING"; session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 1
    with factory() as session:
        session.delete(session.get(main.Task, old_id)); session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["failed"] == 0
    with engine.connect() as connection:
        assert connection.execute(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.entity_type == "task_heads", rm.ledger.c.entity_id == identity)).first() is None


def test_task_rollup_follows_wave_owner_without_rewriting_task_history(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        target = main.Source(name="inactive-owner", s3_bucket="inactive", aws_region="sa-east-1",
            destination_bucket="inactive", migration_project_id=project, archived_at=rm.now())
        session.add(target); session.flush(); target_id = target.id
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="POLL_RESTORE", state="RUNNING",
            lease_expires_at=rm.now()-timedelta(minutes=1)))
        session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 1
    with factory() as session:
        session.get(main.Wave, identity).source_id = target_id
        session.commit()
        expected = main.operational_alerts(session=session)
    settle(engine)
    assert alerts(engine) == expected
    assert alerts(engine)["tasks"]["stale_leases"] == 0
    with factory() as session:
        session.get(main.Wave, identity).source_id = source; session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 1


def test_task_lease_becomes_stale_without_browser_and_renews_with_strict_time_boundary(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    deadline = at+timedelta(seconds=30)
    with factory() as session:
        identity = wave(session, source)
        task = main.Task(wave_id=identity, kind="POLL_RESTORE", state="RUNNING", lease_expires_at=deadline)
        session.add(task); session.commit(); task_id = task.id
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 0
    at = deadline
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 0
    at += timedelta(microseconds=1)
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 1
    with factory() as session:
        session.get(main.Task, task_id).lease_expires_at = at+timedelta(minutes=5); session.commit()
    settle(engine)
    assert alerts(engine)["tasks"]["stale_leases"] == 0


def test_transfer_heartbeat_reschedules_expiry_without_refreshing_task_head(fixture, monkeypatch):
    from app import console_panel_routing as routing
    engine, factory, _, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: at)
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    first, second = at+timedelta(seconds=30), at+timedelta(seconds=90)
    with factory.begin() as session:
        task = main.Task(wave_id=wave(session, source), kind='TRANSFER_CONTINUOUS',
                         state='RUNNING', lease_expires_at=first)
        session.add(task)
        session.flush()
        identity = task.id

    def applied(kind):
        with engine.connect() as connection:
            return json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == kind)))

    settle(engine)
    head, before = applied('task_heads'), applied('tasks')
    with factory.begin() as session:
        session.get(main.Task, identity).lease_expires_at = second
    with engine.connect() as connection:
        live = rm._payloads(connection, [dict(entity_type='tasks', entity_id=identity)])[('tasks', identity)]
    assert live['report_record']
    assert routing.progress_mode('tasks', before, live) == 'transfer_heartbeat'
    assert not routing.transfer_heartbeat(before, {**live, 'report_record': None})
    assert not routing.transfer_heartbeat(before, {**live, 'report_record_digest': '0'*64})
    with monkeypatch.context() as check:
        def no_rewrite(*args, **kwargs):
            pytest.fail('Healthy heartbeat should not rebuild task heads')
        check.setattr(tasks, 'head_contributions', no_rewrite)
        settle(engine)
    after = applied('tasks')
    assert routing.progress_mode('tasks', before, after) == 'transfer_heartbeat'
    assert applied('task_heads') == head
    assert not routing.transfer_heartbeat(after, before)
    for change in (dict(t='FAILED'), dict(s=source+1), dict(w=9999), dict(attempts=9),
                   dict(stale_lease=True), dict(has_error=True), dict(fact_expires_at=None)):
        assert not routing.transfer_heartbeat(before, {**after, **change})
    at = first+timedelta(microseconds=1)
    assert not routing.transfer_heartbeat(before, after)
    settle(engine)
    assert alerts(engine)['tasks']['stale_leases'] == 0
    at = second+timedelta(microseconds=1)
    settle(engine)
    assert alerts(engine)['tasks']['stale_leases'] == 1


def test_polling_is_not_retry_and_numeric_metrics_require_the_codec_version():
    base = {"task_version": 1, "t": "READY", "kind": "POLL_RESTORE", "failure_count": 7, "has_error": True}
    assert tasks.metrics(base)["retrying_tasks"] == 0
    assert tasks.metrics({**base, "kind": "TRANSFER_CONTINUOUS"})["retrying_tasks"] == 1
    assert tasks.metrics({**base, "kind": "TRANSFER_CONTINUOUS", "has_error": False})["retrying_tasks"] == 0
    assert tasks.metrics({**base, "task_version": 0}) == {}


def test_stall_deadline_equality_does_not_consume_the_only_future_wakeup(fixture, monkeypatch):
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    seed(factory, project, source, at)
    with factory() as session:
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.state == "TRANSFERRING")):
            obj.transfer_progress_at = at-timedelta(minutes=10)
        session.commit()
    settle(engine)
    assert alerts(engine)["transfers"]["stalled"] == 0
    at += timedelta(microseconds=1)
    settle(engine)
    assert alerts(engine)["transfers"]["stalled"] == 1


def test_v27_upgrade_is_metadata_only_and_replays_task_heads_in_budget(fixture):
    from app import production_migrations as migrations, console_read_facts as facts
    engine, factory, _project, source = fixture
    with factory() as session:
        identity = wave(session, source)
        session.add(main.Task(wave_id=identity, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=3, error="failed"))
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        # This isolated historical schema predates the v148 live inputs.
        from app import console_flight_live_inputs
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 30):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)"),
                {"v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type == "task_heads"))
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension == "latest-task"))
        for task_id, raw in connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == "tasks")):
            payload = json.loads(raw)
            for name in ("task_version", "failure_count", "has_error", "stale_lease", "task_created_at"):
                payload.pop(name, None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == "tasks", rm.ledger.c.entity_id == task_id
                ).values(payload_json=rm.dumps(payload)))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/operational-alerts"))
    statements = []
    def capture(_c, _cur, statement, *_args):
        statements.append(statement.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in statement for statement in statements for marker in (
        "from objects", "from tasks", "from transfer_queue_items", "update objects", "update tasks", "update transfer_queue_items"))
    with engine.connect() as connection:
        assert not facts.ready(connection, tenant)
        assert rm.read_snapshot(connection, "ui/source-summary", source)["availability"] == "STALE"
    for _ in range(100):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"] + result.get("inventory_processed", 0) <= 3
        if not result["facts_pending"] and not result["panels_pending"]:
            break
    else:
        pytest.fail("Task upgrade did not converge")
    assert alerts(engine)["tasks"]["failed"] == 1
    assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert facts.ready(connection, tenant)


def test_postgres_task_head_ignores_late_older_commit_and_rolls_back_with_ack(postgres, monkeypatch):
    engine = postgres
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE sources ADD COLUMN archived_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE waves ADD COLUMN source_id BIGINT, ADD COLUMN status TEXT"))
        connection.execute(text("CREATE TABLE tasks (id BIGINT PRIMARY KEY,wave_id BIGINT,kind TEXT,state TEXT,"
            "attempts INTEGER,failure_count INTEGER,error TEXT,available_at TIMESTAMPTZ,lease_expires_at TIMESTAMPTZ,created_at TIMESTAMPTZ)"))
        connection.execute(text("INSERT INTO sources(id) VALUES(1)"))
        connection.execute(text("INSERT INTO waves(id,source_id,status) VALUES(10,1,'RESTORING')"))
        connection.execute(text("INSERT INTO tasks VALUES(100,10,'POLL_RESTORE','READY',1,0,NULL,now(),NULL,now())"))
        rm.install(connection, entities=("tasks", "waves"))
    rm.start_bootstrap(engine); settle(engine)
    def head():
        with engine.connect() as connection:
            return json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == "task_heads", rm.ledger.c.entity_id == 10)))
    delayed = engine.connect()
    transaction = delayed.begin()
    try:
        delayed.execute(text("INSERT INTO tasks VALUES(50,10,'SUBMIT_BATCH_RESTORE','FAILED',1,4,'old',now(),NULL,now())"))
        with engine.begin() as connection:
            connection.execute(text("INSERT INTO tasks VALUES(200,10,'TRANSFER_CONTINUOUS','READY',1,2,'retry',now(),NULL,now())"))
        settle(engine)
        assert head()["task_id"] == 200
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    settle(engine)
    assert head()["task_id"] == 200
    with engine.begin() as connection:
        connection.execute(text("UPDATE tasks SET state='FAILED',failure_count=3 WHERE id=200"))
    with monkeypatch.context() as patch:
        patch.setattr(rm, "_publish", lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("test crash")))
        with pytest.raises(RuntimeError, match="test crash"):
            rm.consume(engine)
    assert head()["t"] == "READY"
    with engine.connect() as connection:
        assert connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "tasks")) == 200
    settle(engine)
    assert head()["t"] == "FAILED"
    from sqlalchemy.orm import Session
    with engine.connect() as connection, Session(bind=connection, join_transaction_mode="rollback_only") as session:
        view = rm.panels.View(connection, rm.state(connection)["tenant_id"], session)
        assert tasks.alerts(view)["tasks"]["failed"] == 1
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM tasks WHERE id=200"))
    settle(engine)
    assert head()["task_id"] == 100
