"""Real PostgreSQL race tests; opt-in URL is restricted to the local test DB."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import os
from threading import Event
import uuid

import pytest
from sqlalchemy import create_engine, insert, select, text
from sqlalchemy.engine import make_url

from app import maintenance as m


@pytest.fixture
def postgres():
    raw = os.getenv("RAIJIN_TEST_POSTGRES_URL")
    if not raw:
        pytest.skip("Set RAIJIN_TEST_POSTGRES_URL to the isolated local PostgreSQL test database")
    url = make_url(raw)
    assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test", "Refusing to test against a non-test database"
    schema = "maintenance_test_" + uuid.uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    try:
        m.metadata.create_all(engine)
        with engine.begin() as connection:
            # Minimal domain fixtures keep these tests independent of model
            # enums; all barrier locking uses the actual production tables.
            connection.execute(text("CREATE TABLE runtime_settings (id INTEGER PRIMARY KEY, continuous_transfer_drain_requested BOOLEAN, deep_audit_queue_paused BOOLEAN)"))
            connection.execute(text("INSERT INTO runtime_settings VALUES (1, true, false)"))
            connection.execute(text("CREATE TABLE tasks (id BIGINT PRIMARY KEY, state TEXT)"))
            connection.execute(text("CREATE TABLE transfer_queue_items (id BIGINT PRIMARY KEY, state TEXT)"))
            connection.execute(text("CREATE TABLE discovery_jobs (id BIGINT PRIMARY KEY, state TEXT)"))
            m.locked_control(connection)
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def acknowledge(engine):
    for component in m.COMPONENTS:
        assert m.admit(engine, component, worker=True) is None


@pytest.mark.parametrize('shared', [False, True])
def test_enter_waits_for_admission_commit_and_tracks_the_already_admitted_unit(postgres, shared):
    locked, allow_commit, entered = Event(), Event(), Event()
    token = uuid.uuid4().hex

    def in_progress_admission():
        with postgres.begin() as connection:
            current = m.locked_control(connection, shared=shared)
            connection.execute(insert(m.operations).values(id=token, component="raikou-sei", process_id=m.PROCESS_ID,
                generation=current["generation"], started_at=datetime.now(timezone.utc)))
            locked.set()
            assert allow_commit.wait(5)

    def request_maintenance():
        result = m.enter(postgres, actor="test", reason="race test")
        entered.set()
        return result

    with ThreadPoolExecutor(max_workers=2) as pool:
        admitted = pool.submit(in_progress_admission)
        assert locked.wait(5)
        maintenance = pool.submit(request_maintenance)
        assert not entered.wait(.15), "Maintenance must serialize with admission"
        allow_commit.set()
        admitted.result(timeout=5)
        maintenance.result(timeout=5)
    assert m.admit(postgres, "new-operation") is None
    acknowledge(postgres)
    assert not m.status(postgres, inspect_work=False)["quiescent"]
    m.finish(postgres, token, "raikou-sei")
    assert m.status(postgres, inspect_work=False)["quiescent"]


def test_admission_waiting_behind_maintenance_cannot_escape_the_barrier(postgres):
    locked, release = Event(), Event()

    def activate():
        with postgres.begin() as connection:
            current = m.locked_control(connection)
            connection.execute(m.control.update().where(m.control.c.id == 1).values(active=True, generation=current["generation"]+1, state="DRAINING"))
            locked.set()
            assert release.wait(5)

    with ThreadPoolExecutor(max_workers=2) as pool:
        activation = pool.submit(activate)
        assert locked.wait(5)
        admission = pool.submit(m.admit, postgres, "new-operation")
        assert not admission.done()
        release.set()
        activation.result(timeout=5)
        assert admission.result(timeout=5) is None


def test_held_workers_and_empty_leases_do_not_hide_a_crashed_operation(postgres):
    token = m.admit(postgres, "raikou-ko", worker=True)
    m.enter(postgres, actor="test", reason="crash test")
    acknowledge(postgres)
    with postgres.begin() as connection:
        connection.execute(text("UPDATE maintenance_operations SET process_id='crashed-process', started_at='2020-01-01' WHERE id=:id"), {"id":token})
    assert not m.status(postgres, inspect_work=False)["quiescent"]
    # A new process must not be able to acknowledge someone else's work.
    m.finish(postgres, token, "raikou-ko", worker=True)
    assert not m.status(postgres, inspect_work=False)["quiescent"]


def test_real_schema_upgrade_and_worker_restart_preserve_external_restore_and_backlog(postgres, monkeypatch):
    from datetime import timedelta
    from pathlib import Path
    password=Path("/tmp/raijin-maintenance-pg-test-password")
    password.write_text("maintenance-test-only", encoding="utf-8")
    monkeypatch.setenv("DATABASE_URL", "sqlite+pysqlite:///:memory:")
    monkeypatch.setenv("POSTGRES_PASSWORD_FILE", str(password))
    from sqlalchemy.orm import sessionmaker
    from app import main, real_worker, restore_execution, discovery_execution, audit_execution, transfer_execution
    from app.production_migrations import migrate, MIGRATION_DESCRIPTIONS, migration_checksum, PRODUCTION_SCHEMA_VERSION
    with postgres.begin() as connection:
        for table in ("tasks", "discovery_jobs", "transfer_queue_items", "runtime_settings"):
            connection.execute(text(f"DROP TABLE {table}"))
        m.metadata.drop_all(connection)
        main.Base.metadata.create_all(connection)
        # Reproduce the v18 baseline; v19 must create only its additive state.
        m.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, description TEXT NOT NULL, checksum VARCHAR(64), applied_at TIMESTAMPTZ DEFAULT now())"))
        for version in range(1, 19):
            connection.execute(text("INSERT INTO raijin_schema_revisions (version,description,checksum) VALUES (:v,:d,:c)"),
                {"v":version,"d":MIGRATION_DESCRIPTIONS[version],"c":migration_checksum(version,MIGRATION_DESCRIPTIONS[version])})
    factory = sessionmaker(bind=postgres, expire_on_commit=False)
    tomorrow = datetime.now(timezone.utc) + timedelta(hours=12)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1, continuous_transfer_drain_requested=True))
        source = main.Source(name="static", s3_bucket="bucket", aws_region="us-east-1", destination_bucket="dest")
        session.add(source); session.flush()
        wave = main.Wave(source_id=source.id,name="wave-64",status="RESTORING",batch_job_id="accepted-job",restore_tier="BULK",restore_days=4,max_bytes=1024)
        session.add(wave); session.flush()
        task = main.Task(wave_id=wave.id,kind="POLL_RESTORE",state="READY",available_at=tomorrow,worker_id="historical-worker")
        session.add(task)
        for number in range(30):
            obj=main.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key=f"backlog-{number}",size_bytes=1024,state="RESTORED",storage_class="STANDARD")
            session.add(obj);session.flush()
            session.add(main.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=obj.id,state="READY",size_bytes=1024))
        session.commit()
        task_id, wave_id = task.id, wave.id
    assert migrate(postgres,main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    entered=m.enter(postgres,actor="supervised-cli",reason="first protocol installation")
    for module in (real_worker,restore_execution,discovery_execution,audit_execution,transfer_execution):
        monkeypatch.setattr(module,"SessionLocal",factory)
    real_worker.run_once("raikou-shin")
    for module in (restore_execution,discovery_execution,audit_execution,transfer_execution):
        module.run_once()
    from app import console_read_worker
    stopped = Event()
    console_read_worker.start(postgres,mode='producer',stop=stopped,
        boundary=lambda _state:stopped.set(),blocking=True)
    assert m.status(postgres)["quiescent"]
    m.mark(postgres,"UPDATING",execution_id=entered["execution_id"])
    postgres.dispose()  # All following evidence is reread from new connections.
    assert m.status(postgres)["state"] == "UPDATING"
    m.mark(postgres,"PAUSED_AFTER_UPDATE",execution_id=entered["execution_id"])
    m.resume(postgres,execution_id=entered["execution_id"])
    with factory() as session:
        assert session.get(main.Task,task_id).available_at == tomorrow
        assert session.get(main.Task,task_id).state == "READY"
        assert session.get(main.Wave,wave_id).batch_job_id == "accepted-job"
        assert session.get(main.RuntimeSettings,1).continuous_transfer_drain_requested
        assert len(list(session.scalars(select(main.TransferQueueItem.id)))) == 30


def test_empty_lease_safety_check_uses_state_index_with_large_pending_backlog(postgres):
    with postgres.begin() as connection:
        connection.execute(text("CREATE INDEX maintenance_test_queue_state ON transfer_queue_items(state)"))
        connection.execute(text("INSERT INTO transfer_queue_items SELECT value, 'READY' FROM generate_series(1,100000) AS value"))
        connection.execute(text("ANALYZE transfer_queue_items"))
        plan = connection.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT 1 FROM transfer_queue_items WHERE state='LEASED' LIMIT 1")).scalar()[0]
    def nodes(node):
        return [node] + [nested for child in node.get("Plans",[]) for nested in nodes(child)]
    assert any("Index" in node["Node Type"] for node in nodes(plan["Plan"]))
    assert all(node.get("Rows Removed by Filter",0) == 0 for node in nodes(plan["Plan"]))
    m.enter(postgres,actor="test",reason="large backlog")
    acknowledge(postgres)
    assert m.status(postgres,inspect_work=False)["quiescent"]
