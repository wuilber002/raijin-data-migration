"""Operational metadata remains bounded and preserves task/discovery evidence."""

from datetime import timedelta

from fastapi.encoders import jsonable_encoder
from sqlalchemy import event

from app import main, console_read_models as rm
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_panels import assert_contract


def test_active_operations_keeps_top_twenty_per_kind_and_source_only_events(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    at = fixed-timedelta(hours=1)
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        wave = main.Wave(source_id=source, name="running-wave", max_bytes=10**9,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(wave); session.flush()
        session.add_all([main.Task(wave_id=wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at)
            for _ in range(30)])
        session.add_all([main.DiscoveryJob(source_id=source, state="RUNNING", created_at=at,
            processing_started_at=at, checkpoint_recorded_at=at+timedelta(seconds=1),
            checkpoint_objects_observed=10, checkpoint_target_objects=100,
            mode="INTELLIGENT_TIERING_ARCHIVE_PROBE") for _ in range(30)])
        session.add_all([main.Event(source_id=source, kind="DISCOVERY_PROGRESS", message="checkpoint",
            created_at=at+timedelta(seconds=5)),
            main.Event(source_id=source, wave_id=wave.id, kind="RESTORE_PROGRESS", message="wave event",
                created_at=at+timedelta(seconds=6))])
        archived = main.Source(name="archived", s3_bucket="archived", aws_region="sa-east-1",
            destination_bucket="archived", migration_project_id=project, archived_at=at)
        session.add(archived); session.flush()
        archived_wave = main.Wave(source_id=archived.id, name="archived-wave", max_bytes=100,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(archived_wave); session.flush()
        session.add(main.Task(wave_id=archived_wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at))
        another = main.Source(name="another-active", s3_bucket="another", aws_region="sa-east-1",
            destination_bucket="another", migration_project_id=project)
        session.add(another); session.flush()
        another_wave = main.Wave(source_id=another.id, name="another-wave", max_bytes=100,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(another_wave); session.flush()
        session.add(main.Task(wave_id=another_wave.id, kind="POLL_RESTORE", state="RUNNING", created_at=at))
        session.commit()
        expected = jsonable_encoder(main.active_operations(project_id=project, session=session))
    settle(engine)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "ui/active-operations", project)
    projected.pop("read_model")
    assert_contract(projected, expected)
    assert projected["shown"] == 40
    assert {item["last_event_kind"] for item in projected["items"] if item["kind"] == "DISCOVERY"} == {"DISCOVERY_PROGRESS"}
    assert {item["last_event_kind"] for item in projected["items"] if item["kind"] == "TASK"} == {"RESTORE_PROGRESS", None}
    assert any(item["source_name"] == "another-active" for item in projected["items"])
    assert rm.panels.configure_reader(engine, "active-operations", project, promote=True)["matches"]
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.active_operations(project_id=project, session=session)["shown"] == 40
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from tasks", "from discovery_jobs", "from events", "from objects", "count(", "sum(", "max("))
