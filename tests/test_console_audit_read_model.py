"""Audit snapshots preserve evidence, compensate resets and keep GETs light."""

from datetime import timedelta
import json
import pytest

from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_facts as facts
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_panels import assert_contract


def test_audit_panel_preserves_full_contract_and_never_scans_objects_when_promoted(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    at = fixed-timedelta(minutes=10)
    with factory() as session:
        wave = main.Wave(source_id=source, name="audit-wave", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        objects = list(session.scalars(select(main.ObjectRecord).order_by(main.ObjectRecord.id)))
        for number, obj in enumerate(objects):
            obj.wave_id = wave.id
            obj.audit_started_at = at+timedelta(seconds=number)
            obj.audit_progress_bytes = [1000, 250, 125][number]
            obj.audit_rate_mbps = 2.5
        objects[0].integrity_verified_at = at+timedelta(seconds=10)
        objects[1].integrity_error = "synthetic checksum mismatch"
        session.add(main.Task(wave_id=wave.id, kind="VERIFY_WAVE", state="RUNNING", created_at=at))
        session.add(main.Event(wave_id=wave.id, kind="INTEGRITY_VERIFICATION_COMPLETED",
            message="persisted evidence", created_at=at+timedelta(seconds=20)))
        session.commit()
        expected = jsonable_encoder(main.deep_audits(project_id=project, session=session))
    settle(engine)
    with engine.begin() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        assert_contract(jsonable_encoder(main.deep_audits(project_id=project, session=view.session)), expected)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "ui/deep-audits", project)
    projected.pop("read_model")
    assert_contract(projected, expected)
    audit = projected["audits"][0]
    assert (audit["objects_checked"], audit["failed"], audit["bytes_checked"], audit["rate_mbps"]) == (2, 1, 1375, 2.5)
    assert audit["elapsed_seconds"] == 20
    assert rm.panels.configure_reader(engine, "deep-audits", project, promote=True)["matches"]
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.deep_audits(project_id=project, session=session)["audits"][0]["wave_id"] == wave_id
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from tasks", "from events", "from transfer_queue_items", "count(", "sum("))
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET integrity_error=NULL,integrity_verified_at=NULL,"
            "audit_started_at=NULL,audit_progress_bytes=0,audit_rate_mbps=0 WHERE wave_id=:id"), {"id": wave_id})
        connection.execute(text("DELETE FROM events WHERE wave_id=:id"), {"id": wave_id})
    settle(engine)
    with engine.connect() as connection:
        audit = rm.published_payload(connection, "ui/deep-audits", project)["audits"][0]
        assert (audit["objects_checked"], audit["failed"], audit["bytes_checked"], audit["rate_mbps"]) == (0, 0, 0, 0)
        assert audit["started_at"] is None and audit["completed_at"] is None
        assert connection.execute(select(facts.facts.c.entity_id).where(facts.facts.c.entity_type == "audit_objects")).first() is None


def test_v24_upgrade_registers_bounded_replay_without_a_startup_inventory_scan(fixture):
    from app import console_flight_live_inputs, production_migrations as migrations
    engine, factory, project, source = fixture
    at = rm.now()-timedelta(hours=1)
    with factory() as session:
        wave = main.Wave(source_id=source, name="old audit", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="COMPLETED")
        session.add(wave); session.flush()
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        obj.wave_id, obj.audit_started_at, obj.integrity_verified_at = wave.id, at, at+timedelta(seconds=3)
        obj.audit_progress_bytes = 1000
        session.add(main.Task(wave_id=wave.id, kind="VERIFY_WAVE", state="SUCCEEDED", created_at=at))
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        # Restore a synthetic v24 contribution ledger: it knew verified_at,
        # but had no audit counters, typed facts or captured Event inventory.
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 27):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)"),
                {"v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        for row in connection.execute(select(rm.ledger)).mappings().all():
            payload = json.loads(row["payload_json"])
            for field in ("detail_version", "audit_started_at", "audit_bytes", "audit_mbps", "audit_error", "last_progress_at", "restore_attempt_id"):
                payload.pop(field, None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == row["entity_type"],
                rm.ledger.c.entity_id == row["entity_id"]).values(payload_json=rm.dumps(payload)))
        for row in connection.execute(select(rm.cells)).mappings().all():
            values = {key: value for key, value in json.loads(row["metrics_json"]).items() if not key.startswith("audit_")}
            connection.execute(update(rm.cells).where(rm.cells.c.scope_type == row["scope_type"],
                rm.cells.c.scope_id == row["scope_id"], rm.cells.c.dimension == row["dimension"]).values(metrics_json=rm.dumps(values)))
        connection.execute(delete(facts.facts).where(facts.facts.c.entity_type.in_(["audit_objects", "verify_tasks", "audit_completion_events"])))
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type == "events"))
        connection.execute(delete(facts.checkpoint).where(facts.checkpoint.c.entity_type == "events"))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/deep-audits"))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("select" in sql and " from objects" in sql for sql in statements)
    with engine.connect() as connection:
        assert not facts.ready(connection, rm.state(connection)["tenant_id"])
    settle(engine)
    with engine.connect() as connection:
        audit = rm.published_payload(connection, "ui/deep-audits", project)["audits"][0]
        assert audit["objects_checked"] == 1 and audit["bytes_checked"] == 1000
        assert audit["elapsed_seconds"] == 3


def test_missing_operational_config_preserves_old_panel_and_never_creates_a_row(fixture):
    engine, factory, project, _ = fixture
    rm.panels.configure_reader(engine, "deep-audits", project, promote=True)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM runtime_settings WHERE id=1"))
    settle(engine)
    with factory() as session:
        previous = main.deep_audits(project_id=project, session=session)
        assert previous["read_model"]["availability"] == "STALE"
        assert "PANEL_BUILD_ERROR" in previous["read_model"]["reason_codes"]
        assert session.get(main.RuntimeSettings, 1) is None
    with engine.begin() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        with pytest.raises(rm.ProjectionUnavailable, match="Configuração operacional"):
            main.runtime_settings(view.session)
        assert connection.execute(text("SELECT id FROM runtime_settings")).first() is None
