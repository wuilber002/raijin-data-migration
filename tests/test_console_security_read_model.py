"""Persisted telemetry must never become an authentication authority."""

from datetime import timedelta
import json
from types import SimpleNamespace

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_facts as facts, console_auth_statistics as stats
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_maintenance_http import http_runtime, client_for
from test_console_read_models_postgres import postgres


def user(session):
    result = main.ConsoleUser(username="never-copy-username", role="ADMIN", password_hash="never-copy-password", must_change_password=False)
    session.add(result); session.flush()
    return result


def compare(engine, factory):
    with factory() as session:
        expected = main.console_security_overview(session)
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        actual = stats.build(view)
    assert jsonable_encoder(actual) == jsonable_encoder(expected)
    assert "never-copy" not in str(actual)
    return actual


def frozen(monkeypatch):
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    return at


def test_complete_security_and_monitoring_dto_preserve_distinct_windows_and_lockout_max(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    at = frozen(monkeypatch)
    with factory() as session:
        admin = user(session)
        session.add_all([
            main.ConsoleSession(user_id=admin.id, token_hash="never-copy-token", csrf_hash="never-copy-csrf",
                idle_expires_at=at+timedelta(minutes=1), expires_at=at+timedelta(hours=1)),
            main.ConsoleSession(user_id=admin.id, token_hash="expired", csrf_hash="x", idle_expires_at=at, expires_at=at+timedelta(hours=1)),
            main.ConsoleAuthAuditEvent(event_type="LOGIN_RATE_LIMITED", result="DENIED", created_at=at-timedelta(minutes=15),
                actor_username=admin.username, detail_json='{"secret":"never-copy-details"}'),
            main.ConsoleAuthAuditEvent(event_type="CSRF_REJECTED", result="SUCCEEDED", created_at=at),
            main.ConsoleAuthAuditEvent(event_type="AUTHORIZATION_DENIED", result="DENIED", created_at=at),
        ])
        for identity, count, age in (("hard-only", 10, 90), ("soft-one", 5, 60), ("soft-two", 5, 0)):
            session.add_all(main.ConsoleLoginAttempt(identity_hash=identity, succeeded=False, created_at=at-timedelta(seconds=age)) for _ in range(count))
        session.commit()
    settle(engine)
    data = compare(engine, factory)
    assert data["security"]["active_lockouts"] == 2  # Not the union of three identities.
    assert data["security"]["failed_logins"] == data["security"]["rate_limited"] == 1
    assert data["security"]["authorization_denied"] == 2
    assert data["security"]["ready_admins"] == 1
    assert data["metrics"] == {"active_console_sessions": 1, "denied_console_events": 2, "csrf_rejections": 1}
    with engine.connect() as connection:
        stored = "".join(connection.scalars(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type.in_(stats.KINDS))))
        assert "never-copy" not in stored and "hard-only" not in stored and "soft-one" not in stored


def test_rolling_windows_session_expiry_and_group_thresholds_advance_without_requests(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        admin = user(session)
        session.add(main.ConsoleSession(user_id=admin.id, token_hash="expiry", csrf_hash="x", idle_expires_at=at+timedelta(seconds=1), expires_at=at+timedelta(hours=1)))
        session.add(main.ConsoleAuthAuditEvent(event_type="LOGIN_FAILED", result="DENIED", created_at=at-timedelta(minutes=15)))
        session.add_all(main.ConsoleLoginAttempt(identity_hash="one", succeeded=False, created_at=at-timedelta(seconds=60)) for _ in range(5))
        session.commit()
    settle(engine)
    assert compare(engine, factory)["security"]["active_lockouts"] == 1
    at += timedelta(microseconds=1)
    settle(engine)
    data = compare(engine, factory)
    assert data["security"]["active_lockouts"] == data["security"]["failed_logins"] == 0
    assert data["metrics"]["active_console_sessions"] == 1
    at += timedelta(seconds=1)-timedelta(microseconds=1)
    settle(engine)
    assert compare(engine, factory)["metrics"]["active_console_sessions"] == 0
    at += timedelta(minutes=15)
    settle(engine)
    with engine.connect() as connection:
        assert connection.execute(select(rm.cells).where(rm.cells.c.dimension.like("auth-attempt:%"))).first() is None
        assert connection.execute(select(facts.facts).where(facts.facts.c.entity_type.in_(stats.CLOCKS.values()))).first() is None


def test_identity_move_compensation_deletion_duplicate_ack_and_user_mutation(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    frozen(monkeypatch)
    with factory() as session:
        admin = user(session); admin_id = admin.id
        session.add_all(main.ConsoleLoginAttempt(identity_hash="one", succeeded=False) for _ in range(5))
        session.commit()
    settle(engine)
    assert compare(engine, factory)["security"]["active_lockouts"] == 1
    with factory() as session:
        moved = session.scalar(select(main.ConsoleLoginAttempt).order_by(main.ConsoleLoginAttempt.id))
        moved.identity_hash = "two"; session.commit(); identity = moved.id
    settle(engine)
    assert compare(engine, factory)["security"]["active_lockouts"] == 0
    with factory() as session:
        session.delete(session.get(main.ConsoleLoginAttempt, identity))
        session.get(main.ConsoleUser, admin_id).enabled = False
        session.commit()
    settle(engine)
    before = compare(engine, factory)
    assert before["security"]["ready_admins"] == 0
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        now = rm.now()
        remaining = connection.scalar(select(main.ConsoleLoginAttempt.id).limit(1))
        rm._upsert(connection, rm.changes, dict(tenant_id=tenant, entity_type="console_login_attempts", entity_id=remaining,
            bootstrap=False, queued_at=now, changed_at=now), ("tenant_id", "entity_type", "entity_id"), ("changed_at",))
    settle(engine)
    assert compare(engine, factory) == before


def test_promoted_gets_and_prometheus_have_no_history_calculation_or_auth_writes(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    assert rm.panels.configure_reader(engine, "console-security", 0, promote=True)["matches"]
    rm.panels.configure_reader(engine, "observability", 0, promote=True)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(" ".join(sql.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            result = main.console_auth_security_summary(session)
            response = main.prometheus_metrics(session)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert result["read_model"]["availability"] == "AVAILABLE"
    assert b"raijin_console_denied_events_15m" in response.body
    assert b'raijin_console_read_model_available{family="console-security"} 1' in response.body
    assert b'raijin_console_read_model_computed_unixtime{family="observability"}' in response.body
    assert not [sql for sql in queries if any("from "+table in sql or "join "+table in sql for table in stats.KINDS)]
    assert not [sql for sql in queries if any(token in sql for token in ("count(", "sum(", "having ", "group by", "from console_read_cells"))]
    assert not [sql for sql in queries if sql.startswith(("insert", "update", "delete"))]
    with engine.begin() as connection:
        connection.execute(update(rm.control).values(updated_at=rm.now()-timedelta(hours=1)))
    with factory() as session:
        stale = main.prometheus_metrics(session).body
    assert b'raijin_console_read_model_available{family="console-security"} 0' in stale
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/console-security"))
    with factory() as session, pytest.raises(HTTPException) as failure:
        main.console_auth_security_summary(session)
    assert failure.value.status_code == 503


def test_actual_rbac_and_revocation_do_not_trust_persisted_session_counters(http_runtime):
    engine, _path = http_runtime
    with engine.begin() as connection:
        rm.install(connection)
    rm.start_bootstrap(engine); settle(engine)
    rm.panels.configure_reader(engine, "console-security", 0, promote=True)
    endpoint = "/api/admin/auth-security-summary"
    assert TestClient(main.app).get(endpoint).status_code == 401
    assert client_for("VIEWER").get(endpoint).status_code == 403
    assert client_for("OPERATOR").get(endpoint).status_code == 403
    assert client_for("ADMIN").get(endpoint).status_code == 200
    with engine.begin() as connection:
        connection.execute(update(main.ConsoleSession).where(main.ConsoleSession.token_hash == main.hash_opaque_token("ADMIN")).values(revoked_at=rm.now()))
    # Deliberately do not consolidate: telemetry still reports a live session,
    # but the auth middleware must immediately reject that revoked token.
    assert client_for("ADMIN").get(endpoint).status_code == 401


def test_builder_cannot_read_auth_history_or_write_a_console_prefixed_domain_table(fixture):
    engine, _factory, _project, _source = fixture
    with engine.begin() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]):
        with pytest.raises(RuntimeError, match="inventory/backlog"):
            connection.execute(select(main.ConsoleAuthAuditEvent.id).limit(1))
        with pytest.raises(RuntimeError, match="domain write"):
            connection.execute(delete(main.ConsoleSession))


def test_local_bootstrap_configuration_is_not_frozen_from_controller_environment(fixture, monkeypatch):
    engine, factory, _project, _source = fixture
    rm.panels.configure_reader(engine, "console-security", 0, promote=True)
    with factory() as session:
        monkeypatch.setattr(main, "web_auth_settings", SimpleNamespace(enabled=False, bootstrap_required=True))
        assert main.console_auth_security_summary(session)["bootstrap_required"] is False
        monkeypatch.setattr(main, "web_auth_settings", SimpleNamespace(enabled=True, bootstrap_required=False))
        assert main.console_auth_security_summary(session)["bootstrap_required"] is True  # No ready admin in this fixture.


def test_private_security_publications_never_reach_the_shared_operational_stream(monkeypatch):
    connection = SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))
    monkeypatch.setattr(rm, "route_enabled", lambda *_a, **_kw: pytest.fail("Private publication entered the shared notifier"))
    rm._notify_publication(connection, "ui/console-security", 0, 987123)


def test_heartbeat_without_changed_values_keeps_version_and_timestamp(fixture, monkeypatch):
    engine, _factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with engine.connect() as connection:
        before = rm.read_snapshot(connection, "ui/console-security", 0)
    at += timedelta(seconds=1)
    with engine.begin() as connection:
        rm.panels.publish(connection, rm.state(connection), {("source", source)}, 999, families={"console-security"})
    settle(engine)
    with engine.connect() as connection:
        after = rm.read_snapshot(connection, "ui/console-security", 0)
    assert (after["version"], after["computed_at"], after["payload"]) == (before["version"], before["computed_at"], before["payload"])


def test_schema32_upgrade_registers_capture_without_history_scan_and_keeps_existing_complete_cards(fixture, monkeypatch):
    from app import console_flight_live_inputs, production_migrations as migrations
    engine, factory, _project, source = fixture
    frozen(monkeypatch)
    with engine.begin() as connection:
        for kind in stats.KINDS:
            for suffix in ("insert", "update", "delete", "old_identity"):
                connection.execute(text(f"DROP TRIGGER IF EXISTS console_capture_{kind}_{suffix}"))
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type.in_(stats.KINDS)))
        connection.execute(delete(facts.checkpoint).where(facts.checkpoint.c.entity_type.in_(stats.KINDS)))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/console-security"))
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 35):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES(:v,:d,:c)"),
                {"v": version, "d": description, "c": migrations.migration_checksum(version, description)})
    with factory() as session:
        user(session)
        session.add_all(main.ConsoleLoginAttempt(identity_hash="upgrade", succeeded=False) for _ in range(12))
        session.commit()
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        migrations.migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not [sql for sql in queries if any("from "+kind in sql for kind in stats.KINDS)]
    rm.consume(engine, batch_size=2)
    with engine.connect() as connection:
        previous = rm.read_snapshot(connection, "source", source)
        assert previous["availability"] == "STALE"
        assert "CAPTURE_UPGRADE_PENDING" in previous["reason_codes"]
        assert previous["payload"]["totals"]["objects"] == 3
    for _ in range(160):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"]+result["inventory_processed"] <= 3
        if result["state"] == "SHADOW" and not any(result[key] for key in ("panels_pending", "facts_pending", "inventory_pending")):
            break
    else:
        pytest.fail("Security capture upgrade did not converge")
    assert compare(engine, factory)["security"]["active_lockouts"] == 1


def test_postgres_claim_rollback_keeps_auth_window_and_clock_delivery_atomic(postgres, monkeypatch):
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with postgres.begin() as connection:
        connection.execute(text("CREATE TABLE console_auth_audit_events(id BIGINT PRIMARY KEY,event_type TEXT,result TEXT,created_at TIMESTAMPTZ)"))
        rm.install(connection, entities=("console_auth_audit_events",))
        connection.execute(text("INSERT INTO console_auth_audit_events VALUES(10,'LOGIN_FAILED','DENIED',:at)"), {"at": at})
    rm.start_bootstrap(postgres); settle(postgres)
    with postgres.connect() as connection:
        before = connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.dimension == "auth-window"))
    at += timedelta(minutes=15, microseconds=1)
    # First tick durably enqueues the temporal boundary. Failing application
    # later must not acknowledge it or change published counters.
    rm.consume(postgres)
    original = rm._publish
    monkeypatch.setattr(rm, "_publish", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("auth test crash")))
    with pytest.raises(RuntimeError, match="auth test crash"):
        rm.consume(postgres)
    with postgres.connect() as connection:
        assert connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.dimension == "auth-window")) == before
        assert connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "console_auth_audit_events")) == 10
    monkeypatch.setattr(rm, "_publish", original)
    settle(postgres)
    with postgres.connect() as connection:
        assert connection.execute(select(rm.cells).where(rm.cells.c.dimension == "auth-window")).first() is None


def test_postgres_late_auth_identity_and_threshold_removal_are_compensated(postgres, monkeypatch):
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with postgres.begin() as connection:
        connection.execute(text("CREATE TABLE console_login_attempts(id BIGINT PRIMARY KEY,identity_hash TEXT,succeeded BOOLEAN,created_at TIMESTAMPTZ)"))
        connection.execute(text("INSERT INTO console_login_attempts SELECT number,'one',false,:at FROM generate_series(10,14) AS number"), {"at": at})
        rm.install(connection, entities=("console_login_attempts",))
    rm.start_bootstrap(postgres); settle(postgres)
    def groups():
        with postgres.connect() as connection:
            raw = connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.dimension == "auth-thresholds"))
            return json.loads(raw) if raw else {}
    assert groups() == {"objects": 1, "hard_lockouts": 0, "soft_lockouts": 1}
    writer = postgres.connect(); transaction = writer.begin()
    try:
        writer.execute(text("INSERT INTO console_login_attempts VALUES(1,'two',false,:at)"), {"at": at})
        with postgres.begin() as connection:
            connection.execute(text("INSERT INTO console_login_attempts SELECT number,'one',false,:at FROM generate_series(20,24) AS number"), {"at": at})
        settle(postgres)
        assert groups() == {"objects": 2, "hard_lockouts": 1, "soft_lockouts": 1}
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        writer.close()
    settle(postgres)
    with postgres.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        assert connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == tenant,
            rm.ledger.c.entity_type == "console_login_attempts", rm.ledger.c.entity_id == 1)) == 1
        connection.execute(text("DELETE FROM console_login_attempts WHERE id>=10"))
    settle(postgres)
    assert groups() == {}
