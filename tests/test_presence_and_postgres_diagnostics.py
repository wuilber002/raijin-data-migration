"""Local-only concurrency and optional PostgreSQL diagnostics regressions."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import os
from threading import Barrier
from types import SimpleNamespace
import uuid

import pytest
from sqlalchemy import create_engine, event, func, select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.orm import Session

from app import main


@pytest.fixture
def postgres():
    raw = os.environ.get("RAIJIN_TEST_POSTGRES_URL")
    if not raw:
        pytest.skip("Set isolated local RAIJIN_TEST_POSTGRES_URL")
    url = make_url(raw)
    assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test"
    schema = "presence_diagnostics_" + uuid.uuid4().hex
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    try:
        main.ConsolePresence.__table__.create(engine)
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


@pytest.mark.parametrize("preexisting", [False, True])
def test_same_browser_concurrent_heartbeats_are_atomic(postgres, preexisting):
    payload = main.ConsolePresenceHeartbeat(session_id=str(uuid.uuid4()))
    first_seen = datetime.now(timezone.utc) - timedelta(seconds=30)
    if preexisting:
        with Session(postgres) as session:
            session.add(main.ConsolePresence(session_id=payload.session_id,
                first_seen_at=first_seen, last_seen_at=first_seen))
            session.commit()
    barrier = Barrier(8)

    def heartbeat(_):
        with Session(postgres) as session:
            barrier.wait(timeout=10)
            return main.console_presence_heartbeat(payload, session)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(heartbeat, range(8)))
    assert all(result == {"active_consoles": 1, "window_seconds": 120} for result in results)
    with Session(postgres) as session:
        assert session.scalar(select(func.count()).select_from(main.ConsolePresence)) == 1
        row = session.get(main.ConsolePresence, payload.session_id)
        if preexisting:
            assert row.first_seen_at == first_seen
        assert row.last_seen_at >= first_seen


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
def test_delayed_heartbeat_cannot_regress_presence(backend, request, monkeypatch):
    engine = request.getfixturevalue("postgres") if backend == "postgres" else create_engine("sqlite://")
    if backend == "sqlite":
        main.ConsolePresence.__table__.create(engine)
    now = datetime.now(timezone.utc)
    payload = main.ConsolePresenceHeartbeat(session_id=str(uuid.uuid4()))
    with Session(engine) as session:
        monkeypatch.setattr(main, "utcnow", lambda: now)
        main.console_presence_heartbeat(payload, session)
        monkeypatch.setattr(main, "utcnow", lambda: now - timedelta(seconds=10))
        main.console_presence_heartbeat(payload, session)
        session.expire_all()
        row = session.get(main.ConsolePresence, payload.session_id)
        assert row.last_seen_at.replace(tzinfo=timezone.utc) == now
        assert row.first_seen_at.replace(tzinfo=timezone.utc) == now
    if backend == "sqlite":
        engine.dispose()


class FakePostgresSession:
    """Catalog responses only; assertions also guard SQL/redaction contracts."""
    bind = SimpleNamespace(dialect=postgresql.dialect())

    def __init__(self, *, installed=True, legacy=False, code=None, missing_columns=False):
        self.installed, self.legacy, self.code = installed, legacy, code
        self.missing_columns = missing_columns
        self.statements = []

    def begin_nested(self):
        return nullcontext()

    def execute(self, statement, parameters=None):
        sql = str(statement)
        self.statements.append(sql)
        assert not any(value in sql.lower() for value in ("select query,", "query as", "create extension", "alter system"))
        rows = []
        if "FROM pg_extension" in sql:
            rows = [{"schema_name": 'metrics"schema'}] if self.installed else []
        elif "FROM pg_attribute" in sql:
            assert parameters == {"relation": '"metrics""schema".pg_stat_statements'}
            timings = ("total_time", "mean_time", "max_time") if self.legacy else (
                "total_exec_time", "mean_exec_time", "max_exec_time")
            names = ["queryid", "calls", "rows", "dbid", *timings]
            rows = [{"attname": name} for name in names if not (self.missing_columns and name == "queryid")]
        elif 'FROM "metrics""schema".pg_stat_statements' in sql:
            if self.code:
                original = RuntimeError("SECRET SQL query/private token")
                original.sqlstate = self.code
                raise ProgrammingError("SECRET SQL", {"password": "SECRET"}, original)
            assert "LIMIT 20" in sql
            assert ("total_time AS total_exec_time" in sql) == self.legacy
            rows = [{"query_id": "123", "calls": 2, "total_exec_time": 3,
                     "mean_exec_time": 1.5, "max_exec_time": 2, "rows": 4}]
        return SimpleNamespace(mappings=lambda: rows)


@pytest.mark.parametrize("legacy", [False, True])
def test_query_fingerprints_use_discovered_schema_and_supported_columns(legacy):
    session = FakePostgresSession(legacy=legacy)
    snapshot = main.postgres_diagnostic_snapshot(session)
    assert snapshot["optional"]["statement_fingerprints"] == {"available": True, "reason": "AVAILABLE"}
    assert snapshot["queries"]["statement_fingerprints"][0]["query_id"] == "123"
    assert "temp_statement_fingerprints" not in snapshot["queries"]
    assert not snapshot["errors"]


def test_lane_lock_evidence_is_bounded_without_sql_or_row_lock():
    session = FakePostgresSession()
    snapshot = main.postgres_diagnostic_snapshot(session)
    assert snapshot['raiju_lock_coverage']['limit'] == 100
    assert snapshot['queries']['raiju_lock_candidates'] == []
    query = next(q for q in session.statements if "to_regclass('runtime_lane_control_states')" in q)
    assert 'LIMIT 101' in query and 'pg_blocking_pids' in query
    assert 'FOR UPDATE' not in query and 'query_start' not in query


def test_absent_extension_is_explicit_and_not_a_programming_error():
    session = FakePostgresSession(installed=False)
    snapshot = main.postgres_diagnostic_snapshot(session)
    assert snapshot["optional"]["statement_fingerprints"]["reason"] == "EXTENSION_NOT_INSTALLED"
    assert "statement_fingerprints" not in snapshot["errors"]
    assert not any("FROM pg_attribute" in sql for sql in session.statements)
    assert not any("FROM pg_stat_statements" in sql for sql in session.statements)


def test_unsupported_columns_are_not_queried():
    session = FakePostgresSession(missing_columns=True)
    snapshot = main.postgres_diagnostic_snapshot(session)
    assert snapshot["optional"]["statement_fingerprints"]["reason"] == "UNSUPPORTED_COLUMNS"
    assert "statement_fingerprints" not in snapshot["errors"]


@pytest.mark.parametrize("code,reason", [("42501", "INSUFFICIENT_PRIVILEGE"),
    ("55000", "PRELOAD_REQUIRED"), ("42P01", "VIEW_UNAVAILABLE"),
    ("42703", "UNSUPPORTED_COLUMNS"), ("XX000", "COLLECTION_FAILED")])
def test_optional_query_failure_preserves_other_evidence_and_redacts_sql(code, reason):
    snapshot = main.postgres_diagnostic_snapshot(FakePostgresSession(code=code))
    assert snapshot["available"]
    assert snapshot["errors"]["statement_fingerprints"] == "ProgrammingError"
    assert snapshot["error_details"]["statement_fingerprints"] == {"sqlstate": code, "reason": reason}
    assert snapshot["optional"]["statement_fingerprints"] == {"available": False, "reason": reason}
    assert "SECRET" not in str(snapshot) and "password" not in str(snapshot)
    assert "database" in snapshot["queries"] and "locks" in snapshot["queries"]


def test_real_postgres_diagnostics_leave_session_usable(postgres):
    with Session(postgres) as session:
        snapshot = main.postgres_diagnostic_snapshot(session)
        assert snapshot["available"]
        assert snapshot["queries"]["database"][0]["database_size_bytes"] > 0
        assert snapshot["queries"]["relation_io"]
        assert "settings" in snapshot["queries"]
        assert snapshot["optional"]["statement_fingerprints"]["reason"] in {
            "EXTENSION_NOT_INSTALLED", "AVAILABLE", "PRELOAD_REQUIRED", "INSUFFICIENT_PRIVILEGE",
        }
        assert session.scalar(select(1)) == 1


def test_real_postgres_failed_section_rolls_back_its_savepoint(postgres):
    def fail_settings(connection, cursor, statement, parameters, context, executemany):
        if "current_setting('server_version')" in statement:
            return "SELECT deliberately_missing_diagnostic_column", parameters
        return statement, parameters

    event.listen(postgres, "before_cursor_execute", fail_settings, retval=True)
    try:
        with Session(postgres) as session:
            snapshot = main.postgres_diagnostic_snapshot(session)
            assert snapshot["errors"]["settings"] == "ProgrammingError"
            assert snapshot["error_details"]["settings"] == {
                "sqlstate": "42703", "reason": "UNSUPPORTED_COLUMNS",
            }
            assert "database" in snapshot["queries"]
            assert "statement_extension" in snapshot["queries"]
            assert session.scalar(select(1)) == 1
            session.commit()
    finally:
        event.remove(postgres, "before_cursor_execute", fail_settings)


@pytest.mark.parametrize("legacy", [False, True])
def test_real_postgres_fingerprint_sql_is_bounded_and_schema_qualified(postgres, monkeypatch, legacy):
    # A test-owned view exercises the SQL without installing an extension or
    # changing shared_preload_libraries on the shared local test server.
    timings = ("total_time", "mean_time", "max_time") if legacy else (
        "total_exec_time", "mean_exec_time", "max_exec_time")
    with postgres.begin() as connection:
        schema = connection.scalar(text("SELECT current_schema()"))
        connection.execute(text(f"""
            CREATE VIEW pg_stat_statements AS
            SELECT oid AS dbid, n::bigint AS queryid, n::bigint AS calls,
                   n::float AS {timings[0]}, 1::float AS {timings[1]},
                   2::float AS {timings[2]}, n::bigint AS rows,
                   (30-n)::bigint AS temp_blks_written, 'SECRET literal in SQL'::text AS query
            FROM pg_database CROSS JOIN generate_series(1, 30) n
            WHERE datname = current_database()
        """))
    with Session(postgres) as session:
        execute = session.execute

        def catalog(statement, parameters=None):
            if "FROM pg_extension" in str(statement):
                return execute(text("SELECT :schema AS schema_name"), {"schema": schema})
            return execute(statement, parameters or {})

        monkeypatch.setattr(session, "execute", catalog)
        snapshot = main.postgres_diagnostic_snapshot(session)
        assert snapshot["optional"]["statement_fingerprints"]["available"]
        rows = snapshot["queries"]["statement_fingerprints"]
        assert len(rows) == 20 and rows[0]["query_id"] == "30"
        assert rows[0]["total_exec_time"] == 30
        spills = snapshot["queries"]["temp_statement_fingerprints"]
        assert len(spills) == 20 and spills[0]["query_id"] == "1"
        assert spills[0]["temp_blocks"] == 29
        assert float(spills[0]["temp_bytes"]) == float(spills[0]["temp_bytes_per_call"]) == (
            29 * int(execute(text("SHOW block_size")).scalar()))
        assert all("query" not in row for row in rows)
        assert "SECRET" not in str(snapshot)
