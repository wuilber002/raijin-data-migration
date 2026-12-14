"""Navigation contracts are preserved; promoted readers only fetch snapshots."""

from datetime import datetime, timedelta
import asyncio
import json

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels, console_read_facts as facts
from test_console_read_models import settle
from test_console_read_models_integration import fixture


def calls(session, project, source):
    return {
        ("sources", 0): {"items": main.list_sources(session, compact=False)},
        ("source-summary", source): main._calculate_source_summary(source, session),
        ("projects", 0): {"items": main.list_migration_projects(False, session)},
        ("project-summary", project): main.migration_project_metrics(
            session, session.get(main.MigrationProject, project), include_costs=False),
        ("waves", source): {"items": main.list_waves(source, session)},
        ("discovery-queue", 0): {"items": main.discovery_queue(session=session)},
        ("discovery-queue", project): {"items": main.discovery_queue(project_id=project, session=session)},
        ("deep-audits", 0): main.deep_audits(session=session),
        ("deep-audits", project): main.deep_audits(project_id=project, session=session),
        ("active-operations", 0): main.active_operations(session=session),
        ("active-operations", project): main.active_operations(project_id=project, session=session),
        ("transfer-queue", 0): main.transfer_queue(session=session),
        ("transfer-queue", project): main.transfer_queue(project_id=project, session=session),
        ("operational-alerts", 0): main.operational_alerts(session=session),
    }


def test_published_sources_panel_includes_region_detection_failure(fixture):
    engine, factory, _, source_id = fixture
    with factory() as session:
        source = session.get(main.Source, source_id)
        source.aws_bucket_region = None
        main.record_event(session, 'SOURCE_BUCKET_REGION_DETECTION_FAILED',
            'Falha ao determinar a região.', source_id=source_id)
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, 'ui/sources', 0)
        source = next(item for item in payload['items'] if item['id'] == source_id)
        assert source['aws_region_detection_failed'] is True


def test_published_sources_panel_includes_region_access_failure(fixture):
    engine, factory, _, source_id = fixture
    with factory() as session:
        source = session.get(main.Source, source_id)
        source.aws_bucket_region = 'us-east-1'
        source.aws_connection_region_id = None
        main.record_event(session, 'SOURCE_REGION_ACCESS_VALIDATION_FAILED',
            'Falha ao validar o acesso.', source_id=source_id)
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, 'ui/sources', 0)
        source = next(item for item in payload['items'] if item['id'] == source_id)
        assert source['aws_region_access_validation_failed'] is True


def assert_contract(actual, expected, path=""):
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys(), path
        for name in expected:
            assert_contract(actual[name], expected[name], path + "." + name)
    elif isinstance(expected, list):
        assert len(actual) == len(expected), path
        for index, entry in enumerate(expected):
            assert_contract(actual[index], entry, path + f"[{index}]")
    else:
        if isinstance(actual, str) and isinstance(expected, str) and len(actual) >= 19 and actual[4:5] == "-" and actual[10:11] == "T":
            # SQLite returns legacy DateTime columns without tzinfo; facts
            # deliberately canonicalize the same UTC instant.
            assert facts.timestamp(actual) == facts.timestamp(expected), path
            return
        assert actual == expected, path


def test_navigation_panels_equal_legacy_full_contracts(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        main._calculate_source_summary(source, session)
    settle(engine)
    with factory() as session:
        expected = {
            key: jsonable_encoder(value) for key, value in calls(session, project, source).items()}
    settle(engine)  # legacy summary may initialize its pre-existing cache
    with engine.connect() as connection:
        assert list(connection.execute(select(facts.panel_jobs))) == []
        for (family, identity), payload in expected.items():
            actual = rm.published_payload(connection, "ui/" + family, identity)
            actual.pop("read_model")
            assert_contract(actual, payload, family)


def test_project_selector_includes_new_metadata_before_catalog_publication(fixture):
    engine, factory, _, _ = fixture
    panels.configure_reader(engine, "projects", 0, promote=True)
    with factory() as session:
        project = main.MigrationProject(name="Just created")
        session.add(project); session.commit(); identity = project.id
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert identity in [row["id"] for row in main.list_migration_projects(True, session)]
            # Only the full summary waits for a background publication.
            assert identity not in [row["id"] for row in main.list_migration_projects(False, session)]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from transfer_queue_items", "count(", "sum("))


def test_operational_project_waves_use_ready_source_snapshots_and_unknown_new_heads(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        wave = main.Wave(source_id=source, name="published", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave.id
        session.commit()
    settle(engine)
    panels.configure_reader(engine, "waves", source, promote=True)
    with factory() as session:
        wave = main.Wave(source_id=source, name="not published yet", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="RESTORE_SCHEDULED")
        session.add(wave); session.commit(); new_id = wave.id
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            result = main.list_project_waves(project, operational=True, session=session)
        rows = {row["id"]: row for row in result["waves"]}
        assert rows[wave_id]["objects"] == 3 and rows[wave_id]["bytes"] == 2000
        assert rows[new_id]["objects"] is None and rows[new_id]["bytes"] is None
        assert result["statistics_preparing_sources"] == [source]
        with engine.begin() as connection:
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/waves"))
        with factory() as session:
            result = main.list_project_waves(project, operational=True, session=session)
        assert len(result["waves"]) == 2 and all(row["objects"] is None for row in result["waves"])
        assert result["statistics_preparing_sources"] == [source]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from transfer_queue_items", "count(", "sum("))


def test_discovery_queue_preserves_checkpoints_focus_and_bounded_history(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    with factory() as session:
        session.add_all([main.DiscoveryJob(source_id=source, state="FAILED", attempts=1,
            error="historical", created_at=fixed-timedelta(hours=2)) for _ in range(25)])
        session.flush()
        historical_id = session.scalar(select(main.DiscoveryJob.id).order_by(main.DiscoveryJob.id))
        active = main.DiscoveryJob(source_id=source, state="RUNNING", attempts=1,
            mode="INTELLIGENT_TIERING_ARCHIVE_PROBE", processing_started_at=fixed-timedelta(seconds=10),
            checkpoint_recorded_at=fixed, checkpoint_objects_observed=10,
            checkpoint_target_objects=100, checkpoint_pages_completed=2, checkpoint_bytes_observed=500)
        session.add(active); session.commit()
        active_id = active.id
        expected = jsonable_encoder(main.discovery_queue(project_id=project, session=session))
    settle(engine)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "ui/discovery-queue", project)
    assert_contract(projected["items"], expected)
    assert expected[0]["estimated_seconds_remaining"] == 90
    assert len(expected[0]["history"]) == 20
    panels.configure_reader(engine, "discovery-queue", project, promote=True)
    queries = []
    def capture(_c, _cur, statement, *_args):
        queries.append(" ".join(statement.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.discovery_queue(project_id=project, session=session)[0]["id"] == active_id
            focused = main.discovery_queue(project_id=project, focus_job_id=historical_id, session=session)
            assert focused[0]["id"] == historical_id
            assert len(focused[0]["history"]) == 20
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("count(" in sql or "sum(" in sql or "max(" in sql for sql in queries)
    assert all(" limit " in sql or "discovery_jobs.id =" in sql for sql in queries if "from discovery_jobs" in sql)


def test_discovery_queue_focus_cannot_escape_project(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        foreign = main.MigrationProject(name="another project")
        session.add(foreign); session.flush()
        foreign_source = main.Source(name="foreign", s3_bucket="foreign", aws_region="us-east-1",
            destination_bucket="foreign", migration_project_id=foreign.id)
        session.add(foreign_source); session.flush()
        job = main.DiscoveryJob(source_id=foreign_source.id, state="RUNNING")
        session.add(job); session.commit(); job_id = job.id
    settle(engine)
    panels.configure_reader(engine, "discovery-queue", project, promote=True)
    with factory() as session:
        assert main.discovery_queue(project_id=project, focus_job_id=job_id, session=session) == []


def test_source_report_uses_payload_intervals_and_compensates_changes(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    at = fixed - timedelta(hours=2)
    with factory() as session:
        wave = main.Wave(source_id=source, name="report-wave", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        obj.wave_id = wave.id
        obj.restore_requested_at = at
        obj.restored_at = at + timedelta(seconds=5)
        obj.restore_expires_at = fixed + timedelta(days=2)
        item = main.TransferQueueItem(source_id=source, wave_id=wave.id, object_id=obj.id,
            size_bytes=obj.size_bytes, state="SUCCEEDED")
        session.add(item); session.flush()
        segment = main.TransferLaneSegment(source_id=source, wave_id=wave.id, queue_item_id=item.id,
            started_at=at, completed_at=at+timedelta(seconds=20), bytes_transferred=1000)
        empty = main.TransferLaneSegment(source_id=source, wave_id=wave.id, queue_item_id=item.id,
            started_at=at-timedelta(days=1), completed_at=at+timedelta(days=1), bytes_transferred=0)
        session.add_all([segment, empty]); session.commit(); segment_id = segment.id
        expected = jsonable_encoder(main.source_report(source, session))
        async def csv_content(response):
            return "".join([chunk.decode() if isinstance(chunk, bytes) else chunk async for chunk in response.body_iterator])
        expected_csv = asyncio.run(csv_content(main.source_report_csv(source, session)))
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, "ui/source-report", source)
        row = rm.published_payload(connection, 'ui/source-report-wave', wave.id)['wave']
    assert payload['source'] == expected['source'] and 'waves' not in payload
    assert_contract(row, expected['waves'][0])
    assert row['transfer_calendar_elapsed_seconds'] == 20
    panels.configure_reader(engine, "source-report", source, promote=True)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.source_report(source, session)["waves"][0]["objects"] == 1
            download = main.source_report_csv(source, session)
            assert download.status_code == 303
            assert download.headers['location'] == f'/?export=source-report&scope_id={source}'
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from objects", "from transfer_queue_items", "from transfer_lane_segments", "count(", "sum("))
    # The explicitly admitted internal reference may still exercise the
    # canonical native CSV bytes; it is not a public request fallback.
    with factory() as session:
        session.info['console_projection_validation'] = True
        assert asyncio.run(csv_content(main.source_report_csv(source, session))) == expected_csv
    with engine.begin() as connection:
        connection.execute(text("UPDATE transfer_lane_segments SET bytes_transferred=0 WHERE id=:id"), {"id": segment_id})
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, 'ui/source-report-wave', wave.id)['wave']['transfer_calendar_elapsed_seconds'] is None


def test_expanding_capture_registers_resume_checkpoints_without_backfill(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type == "transfer_lane_segments"))
        connection.execute(delete(facts.checkpoint).where(facts.checkpoint.c.entity_type == "transfer_lane_segments"))
        assert connection.execute(select(facts.panel_bootstrap)).first() is not None
        rm.install(connection, entities=rm.REPORT_CAPTURE_TABLES)
        checkpoint = connection.execute(select(rm.bootstrap).where(
            rm.bootstrap.c.entity_type == "transfer_lane_segments")).mappings().one()
        assert checkpoint["cursor_id"] == 0 and checkpoint["enumerated"] is False
        assert not facts.ready(connection, tenant)
        assert connection.execute(select(rm.changes)).first() is None
        assert connection.execute(select(facts.panel_bootstrap)).first() is None
        # Re-running DDL must not reset an advanced checkpoint.
        connection.execute(update(rm.bootstrap).where(rm.bootstrap.c.entity_type == "transfer_lane_segments").values(cursor_id=77))
        rm.install(connection, entities=rm.REPORT_CAPTURE_TABLES)
        assert connection.execute(select(rm.bootstrap.c.cursor_id).where(
            rm.bootstrap.c.entity_type == "transfer_lane_segments")).scalar_one() == 77
    settle(engine)


def test_http_read_observer_is_request_local_and_inherits_sync_thread_context(fixture):
    from contextvars import copy_context
    from concurrent.futures import ThreadPoolExecutor
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    def capture_sync():
        panels.note_http_read({"version": 1, "availability": "AVAILABLE"})
    with panels.observe_http_reads() as outer:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(copy_context().run, capture_sync).result()
        assert outer == [{"version": 1, "availability": "AVAILABLE"}]
        with panels.observe_http_reads() as inner:
            capture_sync()
        assert len(inner) == 1 and len(outer) == 1
    capture_sync()
    assert len(outer) == 1


def test_http_metadata_headers_survive_worker_thread_and_do_not_leak():
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path="/api/sources"))
    async def published(_request):
        await asyncio.to_thread(panels.note_http_read, {"version": 7, "availability": "AVAILABLE",
            "computed_at": "2026-12-02T10:00:00+00:00"})
        await asyncio.to_thread(panels.note_http_read, {"version": 8, "availability": "STALE",
            "computed_at": "2026-12-02T10:01:00+00:00"})
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert response.headers["X-Raijin-Read-State"] == "STALE"
    assert response.headers["X-Raijin-Read-Version"] == "7"
    assert response.headers["X-Raijin-Read-Computed-At"] == "2026-12-02T10:00:00+00:00"
    async def legacy(_request):
        return Response()
    assert "X-Raijin-Read-State" not in asyncio.run(main.console_cache_guard(request, legacy)).headers


def test_http_metadata_uses_actual_instants_and_iso_for_naive_utc_and_other_offsets():
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path='/api/sources'))
    async def published(_request):
        panels.note_http_read(dict(version=7, availability='AVAILABLE', computed_at=datetime(2026, 12, 2, 10)))
        panels.note_http_read(dict(version=8, availability='AVAILABLE', computed_at='2026-12-02T08:00:00-03:00'))
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert response.headers['X-Raijin-Read-Computed-At'] == '2026-12-02T10:00:00+00:00'
    assert response.headers['X-Raijin-Read-State'] == 'AVAILABLE'
    assert response.headers['Cache-Control'] == 'no-store'


@pytest.mark.parametrize('unknown', [{}, {'computed_at': None}])
def test_http_metadata_without_time_is_stale_without_inventing_a_reference(unknown):
    from types import SimpleNamespace
    from starlette.responses import Response
    request = SimpleNamespace(url=SimpleNamespace(path='/api/sources'))
    async def published(_request):
        panels.note_http_read(dict(version=7, availability='AVAILABLE', **unknown))
        panels.note_http_read(dict(version=8, availability='AVAILABLE', computed_at='2026-12-02T10:00:00Z'))
        return Response()
    response = asyncio.run(main.console_cache_guard(request, published))
    assert 'X-Raijin-Read-Computed-At' not in response.headers
    assert response.headers['X-Raijin-Read-State'] == 'STALE'
    assert response.headers['X-Raijin-Read-Version'] == '7'
    assert response.headers['Cache-Control'] == 'no-store'


def test_wave_heads_advertise_published_mode_without_counting_the_inventory(fixture):
    from starlette.responses import Response
    engine, factory, _, source = fixture
    with factory() as session:
        response = Response()
        assert main.list_wave_heads(source, session, response=response) == []
        assert response.headers["X-Raijin-Waves-Read-Mode"] == "legacy"
    panels.configure_reader(engine, "waves", source, promote=True)
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            response = Response()
            assert main.list_wave_heads(source, session, response=response) == []
            assert response.headers["X-Raijin-Waves-Read-Mode"] == "published"
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in ("from objects", "from transfer_queue_items", "count(", "sum("))


def test_wave_and_navigation_preserve_restore_history_tasks_and_revisions(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    at = rm.now() - timedelta(hours=2)
    with factory() as session:
        wave = main.Wave(source_id=source, name="restore-wave", max_bytes=10**12,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(wave); session.flush()
        wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave_id
            if obj.object_key == "waiting":
                obj.restore_requested_at = at
                obj.restored_at = at + timedelta(minutes=20)
                obj.restore_expires_at = at + timedelta(days=3)
        session.add(main.Task(wave_id=wave_id, kind="POLL_RESTORE", attempts=1, state="READY"))
        session.add(main.ObjectRecord(source_id=source, wave_id=wave_id, object_key="historical",
            size_bytes=99, is_current_revision=False, state="VERIFIED", storage_class="STANDARD",
            delivery_integrity_status="OCI_ACCEPTED", transfer_started_at=at,
            transferred_at=at+timedelta(seconds=10)))
        session.add_all([main.DiscoveryChange(source_id=source, object_key="modified-low-id",
            detected_at=at+timedelta(minutes=10), change_type="MODIFIED"),
            main.DiscoveryChange(source_id=source, object_key="modified-high-id-older-time",
            detected_at=at, change_type="MODIFIED")])
        session.commit()
        main._calculate_source_summary(source, session)
    settle(engine)
    with factory() as session:
        expected = {key: jsonable_encoder(value) for key, value in calls(session, project, source).items()}
    with engine.connect() as connection:
        assert list(connection.execute(select(facts.panel_jobs))) == []
        for (family, identity), payload in expected.items():
            actual = rm.published_payload(connection, "ui/" + family, identity)
            actual.pop("read_model")
            assert_contract(actual, payload, family)
        assert facts.edge(connection, rm.state(connection)["tenant_id"], "discovery_changes",
            "source", source, "observed_at", last=True, pending=True) == at+timedelta(minutes=10)


def test_promoted_navigation_never_calculates_or_writes(fixture):
    engine, factory, project, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        for family in panels.FAMILIES:
            connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route=family,
                scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
    queries = []
    def capture(_c, _cursor, statement, *_args):
        queries.append(" ".join(statement.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.list_sources(session, compact=False)[0]["id"] == source
            assert main.source_summary(source, session)["objects"] == 3
            assert main.list_migration_projects(False, session)[0]["id"] == project
            assert main.migration_project_report(project, session=session)["id"] == project
            assert main.list_waves(source, session) == []
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in queries for marker in (
        "from objects", "from tasks", "from discovery_changes", "from transfer_queue_items", "count(", "sum("))
    assert not any(sql.startswith(("insert", "update", "delete")) for sql in queries)


def test_missing_promoted_panel_is_not_a_zero_or_legacy_fallback(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/source-summary"))
    with factory() as session, pytest.raises(HTTPException) as failure:
        main.source_summary(source, session)
    assert failure.value.status_code == 503


def test_builder_forbids_inventory_scans_and_domain_mutations(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        with panels.building(connection, tenant) as view:
            with pytest.raises(RuntimeError, match="inventory/backlog"):
                view.session.execute(text("SELECT count(*) FROM objects"))
            with pytest.raises(RuntimeError, match="inventory/backlog"):
                view.session.execute(text('SELECT count(*) FROM "main"."objects"'))
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.commit()
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.flush()
            with pytest.raises(RuntimeError, match="domain write"):
                view.session.execute(text("UPDATE sources SET name='not allowed'"))


def test_bad_panel_isolated_backoff_preserves_snapshot_and_does_not_poison_outbox(fixture, monkeypatch):
    engine, _, _, source = fixture
    with engine.connect() as connection:
        previous = rm.read_snapshot(connection, "ui/source-summary", source)["payload"]
    def fail(*_args, **_kwargs):
        raise ValueError("PRIVATE_PAR_TOKEN_SHOULD_NOT_BE_STORED")
    monkeypatch.setattr(main, "_calculate_source_summary", fail)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=1100 WHERE object_key='copied'"))
    settle(engine)
    with engine.connect() as connection:
        job = connection.execute(select(facts.panel_jobs).where(
            facts.panel_jobs.c.family == "source-summary")).mappings().one()
        assert job["attempts"] == 1 and job["error_code"] == "ValueError"
        assert "PRIVATE" not in str(dict(job))
        assert connection.execute(select(rm.changes)).first() is None
        assert rm.read_snapshot(connection, "source", source)["payload"]["totals"]["bytes"] == 2100
        assert rm.read_snapshot(connection, "ui/source-summary", source)["payload"] == previous


def test_expiration_is_revisited_without_a_new_domain_write_and_is_idempotent(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET restore_requested_at=:at, restored_at=:at, "
            "restore_expires_at=:expiry WHERE object_key='waiting'"),
            {"at": rm.now(), "expiry": rm.now() + timedelta(seconds=30)})
    settle(engine)
    future = rm.now() + timedelta(minutes=2)
    from unittest.mock import patch
    with patch.object(rm, "now", return_value=future):
        settle(engine)
        with engine.connect() as connection:
            totals = rm.read_snapshot(connection, "source", source)["payload"]["all_totals"]
            assert totals["expired_objects"] == 1
        settle(engine)
        with engine.connect() as connection:
            assert rm.read_snapshot(connection, "source", source)["payload"]["all_totals"]["expired_objects"] == 1


def test_waiting_time_refresh_and_failed_panel_are_explicitly_stale(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(facts.panel_jobs.insert().values(tenant_id=control["tenant_id"], family="source-summary",
            scope_id=source, queued_at=rm.now()-timedelta(minutes=2), due_at=rm.now(),
            attempts=0, requested_version=control["version"]))
        connection.execute(update(facts.facts).where(facts.facts.c.entity_type == "objects").values(
            expires_at=rm.now()-timedelta(minutes=1), expiry_accounted=False))
    with factory() as session:
        report = main.source_summary(source, session)
        assert report["read_model"]["availability"] == "STALE"
        assert {"PANEL_LAG", "TIMING_LAG"} <= set(report["read_model"]["reason_codes"])
    with engine.connect() as connection:
        assert "TIMING_LAG" in rm.status_report(connection)["reason_codes"]


def test_v21_metadata_replays_in_bounded_pages_and_blocks_facts_readiness(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(delete(facts.facts))
        connection.execute(delete(facts.checkpoint))
        rows = connection.execute(select(rm.ledger)).mappings().all()
        for row in rows:
            payload = json.loads(row["payload_json"])
            for key in list(payload):
                if key == "panel_version" or key.startswith("fact_"):
                    del payload[key]
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == row["tenant_id"],
                rm.ledger.c.entity_type == row["entity_type"], rm.ledger.c.entity_id == row["entity_id"]).values(
                    payload_json=json.dumps(payload)))
        facts.prepare(connection, control["tenant_id"])
        assert not facts.ready(connection, control["tenant_id"])
    for _ in range(100):
        result = rm.consume(engine, batch_size=3)
        assert result["processed"] + result.get("inventory_processed", 0) <= 3
        if not result.get("facts_pending") and not result.get("panels_pending"):
            break
    else:
        pytest.fail("Facts replay did not converge")
    with engine.connect() as connection:
        assert facts.ready(connection, control["tenant_id"])
        # Only the copied object has a timestamp; untouched inventory is not
        # duplicated in this sparse timing index.
        assert len(connection.execute(select(facts.facts).where(facts.facts.c.entity_type == "objects")).all()) == 1
        assert rm.read_snapshot(connection, "source", source)["payload"]["totals"]["objects"] == 3


@pytest.mark.parametrize("family", sorted(panels.FAMILIES))
def test_explicit_reference_comparison_and_scoped_promotion(fixture, family):
    engine, factory, project, source = fixture
    identity = 0 if family in {"sources", "projects", "operational-alerts", "observability", "console-security"} else project if family in {"project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} else source
    if family == 'wave-cost':
        # Financial publication is deliberately optional. Exercise the same
        # promotion contract with it enabled, not an invented empty snapshot.
        with factory() as session:
            session.get(main.RuntimeSettings, 1).cost_estimation_enabled = True
            wave = main.Wave(source_id=source, name='Financial promotion fixture', max_bytes=10000,
                restore_tier='BULK', restore_days=3)
            session.add(wave); session.flush(); identity = wave.id
            session.commit()
        settle(engine)
    report = panels.configure_reader(engine, family, identity)
    assert report["matches"] is True
    assert report["promoted"] is False
    assert panels.configure_reader(engine, family, identity, promote=True)["promoted"] is True
    with factory() as session:
        assert panels.read(session, family, identity) is not None
    assert panels.configure_reader(engine, family, identity, demote=True)["enabled"] is False
    with factory() as session:
        assert panels.read(session, family, identity) is None


def test_panel_divergence_cannot_be_promoted_or_hidden_by_existing_flag(fixture):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    with engine.begin() as connection:
        row = rm.read_snapshot(connection, "ui/source-summary", source)
        payload = row["payload"]
        payload["objects"] = 99
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/source-summary",
            rm.snapshots.c.scope_id == source).values(payload_json=json.dumps(payload)))
    assert panels.configure_reader(engine, "source-summary", source)["matches"] is False
    with pytest.raises(rm.ProjectionUnavailable, match="Divergência"):
        panels.configure_reader(engine, "source-summary", source, promote=True)
    with factory() as session:
        assert main.source_summary(source, session)["objects"] == 99  # still the published version, never fallback


def test_scope_flag_does_not_enable_another_source(fixture):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, "source-summary", source, promote=True)
    with factory() as session:
        assert panels.read(session, "source-summary", source) is not None
        assert panels.read(session, "source-summary", source+1) is None


def test_scoped_demotion_overrides_a_global_flag(fixture):
    engine, factory, _, source = fixture
    with engine.begin() as connection:
        control = rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=0, enabled=True, verified_version=control["version"], verified_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="source-summary",
            scope_id=source, enabled=True, verified_version=control["version"], verified_at=rm.now()))
    panels.configure_reader(engine, "source-summary", source, demote=True)
    with factory() as session:
        assert panels.read(session, "source-summary", source) is None


@pytest.mark.parametrize("family", ["source-summary", "waves", "source-report"])
def test_orphan_snapshot_does_not_resurrect_a_deleted_source(fixture, family):
    engine, factory, _, source = fixture
    panels.configure_reader(engine, family, source, promote=True)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM sources WHERE id=:id"), {"id": source})
    # Do not consume deletion yet: an old response deliberately still exists.
    with factory() as session, pytest.raises(HTTPException) as failure:
        panels.read(session, family, source)
    assert failure.value.status_code == 404


@pytest.mark.parametrize("family,identity", [("unknown", 1), ("sources", 1), ("waves", 0), ("project-summary", -1)])
def test_invalid_panel_scope_is_rejected(fixture, family, identity):
    with pytest.raises(ValueError, match="scope"):
        panels.configure_reader(fixture[0], family, identity, promote=True)


def test_existing_ledger_seeds_new_panels_without_a_domain_change(fixture):
    engine, _, project, source = fixture
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type.like("ui/%")))
        connection.execute(delete(facts.panel_bootstrap))
        connection.execute(delete(facts.panel_jobs))
        assert connection.execute(select(rm.changes)).first() is None
    settle(engine)
    with engine.connect() as connection:
        for family in panels.FAMILIES:
            identity = 0 if family in {"sources", "projects", "operational-alerts", "observability", "console-security"} else project if family in {"project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} else source
            if family == 'wave-cost':
                # Cost remains disabled in this fixture, with no waves. Its
                # dedicated enabled fixture covers financial bootstrap/readers.
                assert rm.read_snapshot(connection, 'ui/'+family, identity)['payload'] is None
                continue
            assert rm.read_snapshot(connection, "ui/"+family, identity)["payload"] is not None


def test_erasing_a_timestamp_removes_the_sparse_fact_and_corrects_extrema(fixture):
    engine, _, _, source = fixture
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET transferred_at=NULL, state='DISCOVERED' WHERE object_key='copied'"))
    settle(engine)
    with engine.connect() as connection:
        assert connection.execute(select(facts.facts.c.entity_id).where(facts.facts.c.entity_type == "objects")).first() is None
        assert facts.edge(connection, rm.state(connection)["tenant_id"], "objects", "source", source,
            "completed_at", last=True) is None


def test_scheduler_changes_invalidate_project_without_an_object_write(fixture):
    engine, factory, project, _ = fixture
    with factory() as session:
        # Capture identity is the unique project ID, not this row's surrogate ID.
        session.add(main.ProjectSchedulerState(id=77, project_id=project, selection_count=9))
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/project-summary", project)["scheduler"]["selection_count"] == 9
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM project_scheduler_states WHERE id=77"))
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/project-summary", project)["scheduler"]["selection_count"] == 0


def test_active_pipeline_lookup_is_sparse_even_with_newer_completed_history(fixture):
    engine, factory, _, source = fixture
    with factory() as session:
        active = main.DynamicPipelineRun(source_id=source, status="SCHEDULED", scheduled_restores=True)
        session.add(active); session.flush()
        active_id = active.id
        session.add_all([main.DynamicPipelineRun(source_id=source, status="COMPLETED", scheduled_restores=True)
                         for _ in range(25)])
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        with panels.building(connection, rm.state(connection)["tenant_id"]) as view:
            row = view.latest(main.DynamicPipelineRun, "dynamic_pipeline_runs", source,
                scheduled=True, exclude_states=("COMPLETED", "HISTORICAL"))
            assert row.id == active_id
    with engine.begin() as connection:
        connection.execute(text("UPDATE dynamic_pipeline_runs SET status='COMPLETED' WHERE id=:id"), {"id": active_id})
    settle(engine)
    with engine.begin() as connection:
        with panels.building(connection, rm.state(connection)["tenant_id"]) as view:
            assert view.latest(main.DynamicPipelineRun, "dynamic_pipeline_runs", source,
                scheduled=True, exclude_states=("COMPLETED", "HISTORICAL")) is None


def test_source_catalog_retains_sequential_head_and_refreshes_position_only_changes(fixture):
    engine, factory, _, source = fixture
    with factory() as session:
        original = main.DynamicPipelineRun(source_id=source, status='HISTORICAL', scheduled_restores=True)
        session.add(original); session.flush()
        queued = main.DynamicPipelineRun(source_id=source, status='SCHEDULED', scheduled_restores=True, restore_days=12)
        session.add(queued); session.flush()
        clone = main.DynamicPipelineRun(source_id=source, status='IN_PROGRESS', scheduled_restores=True,
            queue_position=original.id, restore_days=7)
        session.add(clone); session.commit()
        clone_id = clone.id
    settle(engine)
    def published():
        with engine.connect() as connection:
            return next(row for row in rm.published_payload(connection, 'ui/sources', 0)['items'] if row['id'] == source)
    with factory() as session:
        legacy = next(row for row in main.list_sources(session, compact=False) if row['id'] == source)
    assert legacy['pipeline_status'] == 'IN_PROGRESS' and legacy['pipeline_restore_days'] == 7
    assert published()['pipeline_status'] == legacy['pipeline_status']
    assert published()['pipeline_restore_days'] == legacy['pipeline_restore_days']
    panels.configure_reader(engine, 'sources', 0, promote=True)
    # No event is inserted and no numeric aggregate changes. The existing
    # durable metadata capture must still invalidate/rebuild the source DTO.
    with engine.begin() as connection:
        connection.execute(text('UPDATE dynamic_pipeline_runs SET queue_position=:position WHERE id=:id'),
            dict(position=clone_id + 100, id=clone_id))
    settle(engine)
    assert published()['pipeline_status'] == 'SCHEDULED'
    assert published()['pipeline_restore_days'] == 12
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with factory() as session:
            result = next(row for row in main.list_sources(session, compact=False) if row['id'] == source)
            assert result['pipeline_status'] == 'SCHEDULED' and result['pipeline_restore_days'] == 12
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert not any(' from dynamic_pipeline_runs' in sql or ' from objects' in sql for sql in statements)
