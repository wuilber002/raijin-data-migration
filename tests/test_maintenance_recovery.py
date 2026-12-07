"""A crashed read-only export is recoverable only with explicit death evidence."""

from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
from pathlib import Path
import sys
from threading import Event
import uuid

import pytest
from sqlalchemy import create_engine, event, insert, select, text, update

from app import maintenance as m
from app.maintenance_recovery import RECOVERABLE_COMPONENT, recover_http_export
from test_maintenance_postgres import postgres


@pytest.fixture(params=("sqlite", "postgres"))
def recovery(request, tmp_path):
    if request.param == "postgres":
        engine = request.getfixturevalue("postgres")
    else:
        engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'recovery.db'}")
        m.metadata.create_all(engine)
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE runtime_settings (id INTEGER PRIMARY KEY, continuous_transfer_drain_requested BOOLEAN, deep_audit_queue_paused BOOLEAN)"))
            connection.execute(text("INSERT INTO runtime_settings VALUES (1, true, true)"))
            for table in ("tasks", "discovery_jobs", "transfer_queue_items"):
                connection.execute(text(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, state TEXT)"))
    token = m.admit(engine, RECOVERABLE_COMPONENT)
    entered = m.enter(engine, actor="test", reason="crashed CSV export")
    for component in m.COMPONENTS:
        assert m.admit(engine, component, worker=True) is None
    process_id = uuid.uuid4().hex
    restarted_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    with engine.begin() as connection:
        connection.execute(update(m.operations).where(m.operations.c.id == token).values(
            process_id=process_id, started_at=restarted_at - timedelta(hours=5)))
    m.mark(engine, "ERROR_PAUSED", execution_id=entered["execution_id"])
    args = dict(execution_id=entered["execution_id"], operation_id=token,
                process_id=process_id, owner_restarted_at=restarted_at)
    yield engine, args
    if request.param == "sqlite":
        engine.dispose()


def test_preview_and_confirmation_preserve_barrier_backlog_policies_and_evidence(recovery):
    engine, args = recovery
    with engine.begin() as connection:
        for table in ("tasks", "discovery_jobs", "transfer_queue_items"):
            connection.execute(text(f"INSERT INTO {table} VALUES (1, 'READY')"))
        other = uuid.uuid4().hex
        connection.execute(insert(m.operations).values(id=other, process_id="f"*32,
            component="raikou-ko", generation=0, started_at=datetime(2020, 1, 1, tzinfo=timezone.utc)))
        before = {table.name: [tuple(row) for row in connection.execute(select(table))]
                  for table in (m.control, m.runs, m.participants)}
        before_policy = tuple(connection.execute(text("SELECT continuous_transfer_drain_requested, deep_audit_queue_paused FROM runtime_settings WHERE id=1")).one())
    preview = recover_http_export(engine, **args)
    assert not preview["confirmed"]
    assert preview["operation"]["id"] == args["operation_id"]
    assert preview["operation"]["generation"] == 0
    with engine.connect() as connection:
        assert connection.execute(select(m.operations.c.id).where(m.operations.c.id == args["operation_id"])).first()
    result = recover_http_export(engine, **args, confirmed=True)
    assert result["confirmed"] and result["maintenance_active"]
    assert result["owner_death_evidence"] == "operator-attested-container-restart"
    with engine.connect() as connection:
        assert connection.execute(select(m.operations.c.id)).scalars().all() == [other]
        assert before == {table.name: [tuple(row) for row in connection.execute(select(table))]
                          for table in (m.control, m.runs, m.participants)}
        for table in ("tasks", "discovery_jobs", "transfer_queue_items"):
            assert connection.execute(text(f"SELECT state FROM {table} WHERE id=1")).scalar() == "READY"
        assert tuple(connection.execute(text("SELECT continuous_transfer_drain_requested, deep_audit_queue_paused FROM runtime_settings WHERE id=1")).one()) == before_policy
    with pytest.raises(m.MaintenanceActive):
        recover_http_export(engine, **args, confirmed=True)


@pytest.mark.parametrize("scenario", [
    "normal", "updating", "draining", "wrong-execution", "wrong-process", "missing-operation",
    "worker", "mutating-http", "unknown-http", "running-owner", "current-process",
    "same-restart", "before-operation", "future-restart", "no-timezone", "future-generation",
    "wrong-protocol", "wrong-generation", "busy-worker", "missing-worker", "missing-control",
    "running-task", "running-discovery", "leased-transfer",
])
def test_ambiguous_live_and_non_export_operations_are_never_removed(recovery, scenario):
    engine, args = recovery
    args = dict(args)
    with engine.begin() as connection:
        if scenario in {"normal", "updating", "draining"}:
            connection.execute(update(m.control).values(state=scenario.upper(), active=scenario != "normal"))
        elif scenario in {"wrong-execution", "wrong-process", "missing-operation"}:
            key = {"wrong-execution": "execution_id", "wrong-process": "process_id", "missing-operation": "operation_id"}[scenario]
            args[key] = "0"*32
        elif scenario in {"worker", "mutating-http", "unknown-http"}:
            component = {"worker": "raikou-ko", "mutating-http": "HTTP POST /api/sources",
                         "unknown-http": "HTTP GET /api/other.csv"}[scenario]
            connection.execute(update(m.operations).values(component=component))
        elif scenario == "running-owner":
            connection.execute(update(m.participants).values(process_id=args["process_id"]))
        elif scenario == "current-process":
            args["process_id"] = m.PROCESS_ID
            connection.execute(update(m.operations).values(process_id=m.PROCESS_ID))
        elif scenario in {"same-restart", "before-operation"}:
            connection.execute(update(m.operations).values(started_at=args["owner_restarted_at"] +
                               timedelta(seconds=scenario == "before-operation")))
        elif scenario == "future-restart":
            args["owner_restarted_at"] = datetime.now(timezone.utc) + timedelta(hours=1)
        elif scenario == "no-timezone":
            args["owner_restarted_at"] = args["owner_restarted_at"].replace(tzinfo=None)
        elif scenario == "future-generation":
            connection.execute(update(m.operations).values(generation=999))
        elif scenario in {"wrong-protocol", "wrong-generation", "busy-worker"}:
            values = {"wrong-protocol": {"protocol": 0}, "wrong-generation": {"generation": 999},
                      "busy-worker": {"state": "BUSY"}}[scenario]
            connection.execute(update(m.participants).values(**values))
        elif scenario == "missing-worker":
            connection.execute(m.participants.delete().where(m.participants.c.component == m.COMPONENTS[0]))
        elif scenario == "missing-control":
            connection.execute(m.control.delete())
        else:
            table, state = {"running-task": ("tasks", "RUNNING"), "running-discovery": ("discovery_jobs", "RUNNING"),
                            "leased-transfer": ("transfer_queue_items", "LEASED")}[scenario]
            connection.execute(text(f"INSERT INTO {table} VALUES (1, :state)"), {"state": state})
    with pytest.raises(m.MaintenanceActive):
        recover_http_export(engine, **args, confirmed=True)
    with engine.connect() as connection:
        assert len(list(connection.execute(select(m.operations)))) == 1


def test_failure_before_commit_keeps_the_original_blocker(recovery):
    engine, args = recovery

    def crash(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.startswith("DELETE FROM maintenance_operations"):
            raise RuntimeError("simulated interrupted recovery")

    event.listen(engine, "after_cursor_execute", crash)
    try:
        with pytest.raises(RuntimeError, match="interrupted recovery"):
            recover_http_export(engine, **args, confirmed=True)
    finally:
        event.remove(engine, "after_cursor_execute", crash)
    with engine.connect() as connection:
        assert connection.execute(select(m.operations.c.id)).scalar() == args["operation_id"]
        assert connection.execute(select(m.control.c.active)).scalar()


def test_cli_preview_and_confirmation_use_the_guarded_recovery(recovery, monkeypatch, capsys):
    engine, args = recovery
    spec = importlib.util.spec_from_file_location("maintenance_recovery_cli", Path("scripts/maintenance-control.py"))
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    monkeypatch.setenv("DATABASE_URL", "sqlite+pysqlite:///:memory:")
    monkeypatch.setattr(cli, "create_engine", lambda *_a, **_k: engine)
    argv = ["maintenance-control.py", "recover-http-export", "--execution-id", args["execution_id"],
            "--operation-id", args["operation_id"], "--process-id", args["process_id"],
            "--owner-restarted-at", args["owner_restarted_at"].isoformat()]
    for confirmed in (False, True):
        monkeypatch.setattr(sys, "argv", [*argv, *(["--confirm"] if confirmed else [])])
        assert cli.main() == 0
        result = json.loads(capsys.readouterr().out)
        assert result["confirmed"] == confirmed
        assert result["operation"]["id"] == args["operation_id"]
        with engine.connect() as connection:
            assert bool(connection.execute(select(m.operations.c.id)).first()) != confirmed
            assert connection.execute(select(m.control.c.active)).scalar()


def test_recovery_rechecks_update_state_after_waiting_for_the_control_lock(postgres):
    token = m.admit(postgres, RECOVERABLE_COMPONENT)
    entry = m.enter(postgres, actor="test", reason="concurrent recovery")
    for component in m.COMPONENTS:
        m.admit(postgres, component, worker=True)
    m.mark(postgres, "ERROR_PAUSED", execution_id=entry["execution_id"])
    owner = uuid.uuid4().hex
    restarted_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    with postgres.begin() as connection:
        connection.execute(update(m.operations).where(m.operations.c.id == token).values(
            process_id=owner, started_at=restarted_at-timedelta(hours=1)))
    started = Event()

    def recover():
        started.set()
        return recover_http_export(postgres, execution_id=entry["execution_id"], operation_id=token,
                                   process_id=owner, owner_restarted_at=restarted_at, confirmed=True)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with postgres.begin() as connection:
            connection.execute(select(m.control).with_for_update()).first()
            result = pool.submit(recover)
            assert started.wait(2)
            assert not result.done()
            connection.execute(update(m.control).values(state="UPDATING"))
        with pytest.raises(m.MaintenanceActive):
            result.result(timeout=5)
    with postgres.connect() as connection:
        assert connection.execute(select(m.operations.c.id)).scalar() == token


@pytest.mark.parametrize("arguments", [
    ["recover-http-export"],
    ["recover-http-export", "--execution-id", "a"*32, "--operation-id", "b"*32,
     "--process-id", "c"*32, "--owner-restarted-at", "2026-12-07T06:57:35"],
    ["status", "--operation-id", "a"*32],
])
def test_cli_rejects_missing_or_ambiguous_evidence_before_connecting(monkeypatch, arguments):
    spec = importlib.util.spec_from_file_location("maintenance_cli", Path("scripts/maintenance-control.py"))
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    monkeypatch.setattr(sys, "argv", ["maintenance-control.py", *arguments])
    monkeypatch.setattr(cli, "create_engine", lambda *_a, **_k: pytest.fail("Must not connect"))
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2
