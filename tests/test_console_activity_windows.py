"""Rolling activity is compensated by the shared, bounded consumer, not GET."""

from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_facts as facts
from test_console_read_models import settle, obj
from test_console_read_models_integration import fixture
from test_console_read_models_postgres import postgres


def values(engine, scope, identity, dimension="activity"):
    with engine.connect() as connection:
        raw = connection.scalar(select(rm.cells.c.metrics_json).where(
            rm.cells.c.scope_type == scope, rm.cells.c.scope_id == identity, rm.cells.c.dimension == dimension))
    return json.loads(raw) if raw else {}


def test_boundaries_advance_without_http_and_keep_counts_when_time_metrics_expire(fixture, monkeypatch):
    engine, factory, _project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        copied = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        copied.size_bytes, copied.transferred_at = 3, at-timedelta(seconds=15)
        restored = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "waiting"))
        restored.restored_at = at-timedelta(seconds=300)  # Legacy window does not require a restore request.
        adopted = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "adopted"))
        adopted.multipart_upload_id = ""
        session.commit()
    settle(engine)
    initial = values(engine, "source", source)
    assert initial == {"objects": 3, "activity_transfer_files_300": 1, "activity_transfer_bytes_300": 3,
        "activity_small_bytes_15": 3, "activity_restored_files_300": 1, "activity_multipart_objects": 1}
    at += timedelta(microseconds=1)
    settle(engine)
    current = values(engine, "source", source)
    assert current["activity_transfer_files_300"] == 1
    assert current.get("activity_small_bytes_15", 0) == current.get("activity_restored_files_300", 0) == 0
    at += timedelta(seconds=285)
    settle(engine)
    current = values(engine, "source", source)
    assert current["objects"] == 3
    assert current.get("activity_transfer_files_300", 0) == current.get("activity_transfer_bytes_300", 0) == 0
    with engine.connect() as connection:
        assert connection.execute(select(facts.facts.c.entity_id).where(facts.facts.c.entity_type == "activity_clocks")).first() is None
        assert connection.execute(select(rm.changes.c.entity_id)).first() is None
    settle(engine)
    assert values(engine, "source", source) == current


def test_revision_move_and_deletion_compensate_both_ownership_axes(fixture, monkeypatch):
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with factory() as session:
        other = main.Source(name="other-activity", s3_bucket="other", aws_region="sa-east-1",
            destination_bucket="other", migration_project_id=project)
        session.add(other); session.flush(); other_id = other.id
        wave = main.Wave(source_id=source, name="activity", status="TRANSFERRING", max_bytes=10**9,
            restore_tier="BULK", restore_days=3)
        session.add(wave); session.flush(); wave_id = wave.id
        copied = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        copied.source_id, copied.wave_id, copied.transferred_at = other_id, wave_id, at
        copied.size_bytes = 10**18+3
        copied.is_current_revision = False
        identity = copied.id
        session.commit()
    settle(engine)
    assert values(engine, "source", source)["objects"] == 2
    assert values(engine, "source", other_id)["activity_transfer_bytes_300"] == 10**18+3
    assert values(engine, "wave", wave_id)["activity_transfer_bytes_300"] == 10**18+3
    assert values(engine, "wave", wave_id, "activity-source:"+str(other_id))["objects"] == 1
    with factory() as session:
        session.get(main.ObjectRecord, identity).source_id = source
        session.commit()
    settle(engine)
    assert values(engine, "source", other_id) == {}
    assert values(engine, "wave", wave_id, "activity-source:"+str(other_id)) == {}
    assert values(engine, "wave", wave_id, "activity-source:"+str(source))["activity_transfer_bytes_300"] == 10**18+3
    with factory() as session:
        session.delete(session.get(main.ObjectRecord, identity)); session.commit()
    settle(engine)
    assert values(engine, "wave", wave_id) == {}
    assert values(engine, "source", source)["objects"] == 2


def test_schema28_upgrade_replays_old_objects_with_shared_budget_not_startup_scan(fixture):
    from app import console_flight_live_inputs, production_migrations as migrations
    engine, _factory, _project, source = fixture
    with engine.begin() as connection:
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 31):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES(:v,:d,:c)"), {
                "v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension.like("activity%")))
        connection.execute(delete(facts.facts).where(facts.facts.c.entity_type == "activity_clocks"))
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == "objects")):
            payload = json.loads(raw)
            for name in ("activity_version", "activity_values", "activity_expires_at"):
                payload.pop(name, None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == "objects", rm.ledger.c.entity_id == identity
                ).values(payload_json=rm.dumps(payload)))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        migrations.migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in statement for statement in statements for marker in (
        "from objects", "from transfer_queue_items", "update objects", "update transfer_queue_items"))
    for _ in range(100):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"]+result.get("inventory_processed", 0) <= 3
        if not result.get("facts_pending") and not result.get("panels_pending"):
            break
    else:
        pytest.fail("Activity upgrade did not converge")
    assert values(engine, "source", source)["activity_transfer_bytes_300"] == 1000
    with engine.connect() as connection:
        assert facts.ready(connection, rm.state(connection)["tenant_id"])


def test_postgres_temporal_expiry_rolls_back_with_ack_and_removes_only_its_object(postgres, monkeypatch):
    engine, at = postgres, rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO sources(id) VALUES(1)"))
        obj(connection, transferred=at-timedelta(seconds=15), state="TRANSFERRED", size=3)
        obj(connection, identity=2, size=7)
    rm.start_bootstrap(engine); settle(engine)
    assert values(engine, "source", 1)["activity_small_bytes_15"] == 3
    at += timedelta(microseconds=1)
    with engine.begin() as connection:
        assert facts.expire_due(connection, rm.state(connection)["tenant_id"], at, 5) == 1
    with monkeypatch.context() as patch:
        patch.setattr(rm, "_publish", lambda *_args, **_kw: (_ for _ in ()).throw(RuntimeError("clock test crash")))
        with pytest.raises(RuntimeError, match="clock test crash"):
            rm.consume(engine)
    assert values(engine, "source", 1)["activity_small_bytes_15"] == 3
    with engine.connect() as connection:
        assert list(connection.scalars(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "objects"))) == [1]
    settle(engine)
    assert values(engine, "source", 1).get("activity_small_bytes_15", 0) == 0
    assert values(engine, "source", 1)["objects"] == 2
