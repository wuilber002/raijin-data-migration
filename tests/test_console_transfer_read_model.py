"""Rich queue must retain every public field and avoid backlog queries on GET."""

from datetime import timedelta

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete, event, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_read_panels import assert_contract


def seed(factory, project, source, now):
    at = now-timedelta(hours=1)
    with factory() as session:
        wave = main.Wave(source_id=source, name="rich-restore", max_bytes=10**9,
            restore_days=3, restore_tier="BULK", status="RESTORING", created_at=at,
            batch_job_id="accepted-local-evidence", batch_job_status="Active")
        paused = main.Wave(source_id=source, name="paused", max_bytes=10**9,
            restore_days=3, restore_tier="BULK", status="PAUSED", created_at=at)
        planned = main.Wave(source_id=source, name="planned", max_bytes=10**9,
            restore_days=3, restore_tier="BULK", status="RESTORE_SCHEDULED", created_at=at,
            planner_mode="IMPORT_PIPELINE", planned_restore_at=now+timedelta(days=1))
        session.add_all([wave, paused, planned]); session.flush()
        attempt = main.RestoreAttempt(wave_id=wave.id, aws_region="sa-east-1", expected_objects=5, job_id="current",
            succeeded_objects=3, completed_at=at+timedelta(minutes=5), created_at=at)
        historical = main.RestoreAttempt(wave_id=wave.id, aws_region="sa-east-1", expected_objects=999, job_id="historical", created_at=at)
        session.add_all([attempt, historical]); session.flush()
        session.add_all([main.Task(wave_id=wave.id, kind="POLL_RESTORE", state="READY", available_at=at, created_at=at),
            main.Task(wave_id=wave.id, kind="POLL_RESTORE", state="RUNNING", available_at=at, created_at=at),
            main.Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state="RUNNING", available_at=now, created_at=at)])
        for index, (state, queue_state) in enumerate([
            ("TRANSFERRING", "LEASED"), ("TRANSFERRED", "LEASED"), ("RESTORED", "LEASED"),
            ("RESTORED", "READY"), ("RESTORED", "RETRY_WAIT"), ("FAILED", "FAILED")]):
            obj = main.ObjectRecord(source_id=source, wave_id=wave.id, object_key="queue-"+str(index),
                size_bytes=1000+index, state=state, storage_class="GLACIER", restore_attempt_id=attempt.id,
                restore_requested_at=at, restored_at=at+timedelta(minutes=10),
                restore_expires_at=now+timedelta(days=2), transfer_started_at=at+timedelta(minutes=20),
                transferred_at=now if state == "TRANSFERRED" else None,
                transfer_progress_at=now-timedelta(minutes=15), transfer_progress_bytes=500,
                transfer_rate_mbps=2.5, transfer_elapsed_seconds=10.25)
            session.add(obj); session.flush()
            session.add(main.TransferQueueItem(source_id=source, project_id=project, wave_id=wave.id,
                object_id=obj.id, size_bytes=obj.size_bytes, state=queue_state, available_at=at,
                restore_expires_at=now+timedelta(days=2), priority_score=100 if index==4 else 10,
                priority_band="CRITICAL" if index==4 else "NORMAL", retry_at=now+timedelta(hours=1) if index==4 else None,
                preemption_successor_item_id=123 if index==0 else None, last_dispatched_at=at,
                lease_expires_at=now+timedelta(minutes=5), predicted_transfer_seconds=8.25,
                decision_reason="known decision", priority_details_json='{"last_transfer_error":"known error"}'))
        obj = main.ObjectRecord(source_id=source, wave_id=paused.id, object_key="paused-item", size_bytes=1,
            state="RESTORED", storage_class="STANDARD")
        session.add(obj); session.flush()
        session.add(main.TransferQueueItem(source_id=source, project_id=project, wave_id=paused.id,
            object_id=obj.id, size_bytes=1, state="READY", available_at=at, priority_score=1000))
        session.add_all([main.Event(source_id=source, wave_id=wave.id, kind="WAVE_CREATED", message="created", created_at=at),
            main.Event(source_id=source, wave_id=wave.id, kind="BATCH_RESTORE_SUBMITTED", message="accepted", created_at=at+timedelta(seconds=1)),
            main.Event(source_id=source, wave_id=wave.id, kind="IGNORED_DIAGNOSTIC", message="not state", created_at=at)])
        session.add(main.TransferDispatchBatch(source_id=source, wave_id=wave.id, started_at=at,
            observed_lane_mbps=5, object_count=10, bytes_planned=10000, worker_target=5))
        session.add(main.TransferAutoscaleState(source_id=source, approved_workers=5, target_workers=5,
            active_workers=1, observed_lane_mbps=5, sample_history_json='[1,2]', observed_at=at))
        session.add_all([main.TransferLaneMeasurement(source_id=source, aggregate_mbps=value,
            observed_at=now-timedelta(seconds=number)) for number, value in enumerate([0, 1, 3, 5, 10])])
        session.add(main.RuntimeLaneControlState(id=1, approved_workers=5, observed_lane_mbps=5, observed_at=at))
        session.add(main.ProjectRestoreAdmissionState(migration_project_id=project, active_slots=1))
        session.commit()
        return wave.id


def test_live_queue_shares_band_scan_and_active_snapshot(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    wave_id = seed(factory, project, source, fixed)
    item = main.TransferQueueItem
    with factory.begin() as session:
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.object_key == "queue-3").values(
            restore_requested_at=None, restored_at=fixed - timedelta(days=10)))
        session.flush()
        expected_timing = main.restore_timing(session, wave_id)
        session.execute(update(item).where(item.state.in_(["LEASED", "FAILED"])).values(
            available_at=fixed - timedelta(days=2)))
        session.execute(update(item).where(item.state == "RETRY_WAIT").values(
            available_at=fixed - timedelta(hours=2), preemption_successor_item_id=321))
    statements = []
    def capture(_connection, _cursor, sql, *_args):
        statements.append(" ".join(sql.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            response = main.transfer_queue(session=session)
            lane = response["continuous_lane"]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert lane["oldest_wait_seconds"] == 7200
    restore = response["waves"][0]["restore"]
    assert {key: restore[key] for key in expected_timing} == expected_timing
    assert len([sql for sql in statements if "min(objects.restore_requested_at)" in sql]) == 1
    assert any("group by objects.wave_id" in sql and "min(objects.restore_requested_at)" in sql
               for sql in statements)
    assert lane["handoff_reservations"] == 1
    assert sum(lane["priority_bands"].values()) == 6
    assert lane["stalled_items"] == 1
    scans = [sql for sql in statements if "group by transfer_queue_items.priority_band" in sql]
    assert len(scans) == 1
    assert "min(transfer_queue_items.available_at)" in scans[0]
    assert "preemption_successor_item_id is not null" in scans[0]
    assert not any("objects.transfer_progress_at <" in sql for sql in statements)


@pytest.mark.parametrize("scoped", [False, True])
def test_rich_queue_is_equal_and_promoted_get_reads_only_published_response(fixture, monkeypatch, scoped):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    wave_id = seed(factory, project, source, fixed)
    with factory.begin() as db:
        control = db.get(main.RuntimeLaneControlState, 1)
        control.host_worker_cap, control.effective_worker_cap, control.target_workers = 11, 4, 3
        project_name = db.get(main.MigrationProject, project).name
        source_name = db.get(main.Source, source).name
    scope = project if scoped else None
    with factory() as session:
        expected = jsonable_encoder(main.transfer_queue(session=session, project_id=scope))
    settle(engine)
    with engine.begin() as connection, panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        assert_contract(jsonable_encoder(main.transfer_queue(session=view.session, project_id=scope)), expected)
    with engine.connect() as connection:
        actual = rm.published_payload(connection, "ui/transfer-queue", scope or 0)
    actual.pop("read_model")
    assert_contract(actual, expected)
    lane = actual["continuous_lane"]
    assert lane["active_items"] == 1 and lane["reconciliation_items"] == 1 and lane["reserved_items"] == 1
    assert lane["worker_capacity"] == 11 and lane["idle_workers"] == 10
    assert lane["copying_sources"] == [dict(project_name=project_name, source_id=source,
                                           source_name=source_name, files=1)]
    assert lane["tier_totals"] == {
        "available": {"GLACIER": {"objects": 1, "bytes": 1003}},
        "retry": {"GLACIER": {"objects": 1, "bytes": 1004}},
        "leased": {"GLACIER": {"objects": 3, "bytes": 3003}},
        "active": {"GLACIER": {"objects": 1, "bytes": 1000}},
        "reserved": {"GLACIER": {"objects": 1, "bytes": 1002}},
    }
    assert lane["stalled_items"] == 1 and lane["handoff_reservations"] == 1
    assert lane["next_decision"]["priority_score"] == 10
    assert actual["waves"][0]["restore"]["batch_progress"]["expected"] == 5
    assert actual['waves'][0]['failed_files']==1 and actual['waves'][0]['failed_bytes']==1005
    assert actual["restore_schedule"]["submitted_or_polling"] == 2
    assert panels.configure_reader(engine, "transfer-queue", scope or 0, promote=True)["matches"]
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            assert main.transfer_queue(session=session, project_id=scope)["continuous_lane"]["leased_items"] == 3
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in sql for sql in statements for marker in (
        "from objects", "from transfer_queue_items", "from events", "from tasks", "count(", "sum("))


def test_p0_display_metadata_is_equal_before_and_after_reader_switch(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, 'utcnow', lambda: fixed)
    wave_id = seed(factory, project, source, fixed)
    with factory.begin() as session:
        session.get(main.Wave, wave_id).planner_mode = 'P0_IMPORT'
    settle(engine)
    for family, reader, field in [('transfer-queue', main.transfer_queue, 'waves'),
                                  ('active-operations', main.active_operations, 'items')]:
        def flags():
            with factory() as session:
                result = reader(session=session, project_id=project)
                rows = list(result[field])
                if family == 'transfer-queue':
                    lane = result['continuous_lane']
                    rows.extend(lane['workers'])
                    rows.extend(lane['recent_dispatches'])
                    if lane.get('next_decision'):
                        rows.append(lane['next_decision'])
                return [(row.get('wave_id'), row.get('express_p0'), row.get('express_configuration_id'))
                        for row in rows]
        expected = flags()
        assert any(identity == wave_id and marked for identity, marked, _ in expected)
        assert all(bool(marked) == (identity == wave_id) for identity, marked, _ in expected)
        assert panels.configure_reader(engine, family, project)['matches'], family
        assert panels.configure_reader(engine, family, project, promote=True)['promoted']
        assert flags() == expected
        assert not panels.configure_reader(engine, family, project, demote=True)['enabled']
        assert flags() == expected
    # Ignoring live P0 decoration must never hide a real domain mismatch.
    published = rm.published_payload
    def mismatched_payload(connection, route, scope, *args, **kwargs):
        payload = published(connection, route, scope, *args, **kwargs)
        if route == 'ui/active-operations' and scope == project:
            payload['shown'] += 1
        return payload
    monkeypatch.setattr(rm, 'published_payload', mismatched_payload)
    assert not panels.configure_reader(engine, 'active-operations', project)['matches']
    with pytest.raises(rm.ProjectionUnavailable, match='Divergência'):
        panels.configure_reader(engine, 'active-operations', project, promote=True)
    assert flags() == expected


def test_mixed_lane_tiers_follow_reclassification_and_dispatch(fixture):
    engine, factory, project, source = fixture
    wave = seed(factory, project, source, rm.now())
    def read():
        settle(engine)
        with engine.connect() as connection:
            return rm.published_payload(connection, "ui/transfer-queue", 0)["continuous_lane"]["tier_totals"]
    assert read()["available"]["GLACIER"]["objects"] == 1
    with factory.begin() as session:
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.object_key == "queue-3")
                        .values(storage_class="STANDARD"))
    assert read()["available"] == {"STANDARD": {"objects": 1, "bytes": 1003}}
    with factory.begin() as session:
        session.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.wave_id == wave,
            main.TransferQueueItem.state == "READY").values(state="MULTIPART_RESUME"))
    tiers = read()
    assert "available" not in tiers
    assert tiers["retry"] == {"STANDARD": {"objects": 1, "bytes": 1003},
                              "GLACIER": {"objects": 1, "bytes": 1004}}


def test_detail_adapter_is_pk_bounded_and_does_not_disable_query_or_write_guards(fixture):
    engine, _, _, _ = fixture
    with engine.begin() as connection, panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        rows = view.point_details("objects", [1], ("id", "object_key"))
        assert rows and rows[0]["id"] == 1
        for name, ids, columns in [("objects", [1], ("size_bytes",)), ("transfer_queue_items", [1], ("lease_token",)),
                                   ("objects", [0], ("id",)), ("objects", list(range(1, 515)), ("id",))]:
            with pytest.raises(ValueError):
                view.point_details(name, ids, columns)
        with pytest.raises(RuntimeError, match="inventory/backlog"):
            view.session.execute(select(main.ObjectRecord.id))
        with pytest.raises(RuntimeError, match="domain write"):
            view.session.execute(text("UPDATE objects SET size_bytes=0"))


def test_foreign_project_archived_paused_controls_and_object_updates_preserve_contract(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    wave_id = seed(factory, project, source, fixed)
    with factory() as session:
        other = main.MigrationProject(name="different owner")
        session.add(other); session.flush()
        for archived in (True, False):
            row = main.Source(name="archived" if archived else "foreign", s3_bucket="outside",
                aws_region="sa-east-1", destination_bucket="outside", migration_project_id=project if archived else other.id,
                archived_at=fixed if archived else None)
            session.add(row); session.flush()
            wave = main.Wave(source_id=row.id, name="external", max_bytes=100,
                restore_days=3, restore_tier="BULK", status="TRANSFERRING")
            session.add(wave); session.flush()
            obj = main.ObjectRecord(source_id=row.id, wave_id=wave.id, object_key="already copied", size_bytes=100,
                state="TRANSFERRED", storage_class="STANDARD")
            session.add(obj); session.flush()
            # Project drain counts the durable queue project, not the source's
            # current project. Include archived and reassociated work exactly.
            session.add(main.TransferQueueItem(source_id=row.id, wave_id=wave.id, object_id=obj.id,
                project_id=project, size_bytes=100, state="LEASED", available_at=fixed-timedelta(days=2)))
        task_wave = main.Wave(source_id=source, name="no backlog yet", max_bytes=100,
            restore_days=3, restore_tier="BULK", status="RESTORING")
        session.add(task_wave); session.flush()
        session.add(main.Task(wave_id=task_wave.id, kind="POLL_RESTORE", state="READY", available_at=fixed))
        session.commit()
    settle(engine)
    for phase in ("before", "after"):
        for scoped in (None, project):
            with factory() as session:
                expected = jsonable_encoder(main.transfer_queue(session=session, project_id=scoped))
            with engine.begin() as connection, panels.building(connection, rm.state(connection)["tenant_id"]) as view:
                actual = jsonable_encoder(main.transfer_queue(session=view.session, project_id=scoped))
            assert_contract(actual, expected, phase)
            assert actual["transfer_controls"]["projects"][str(project)]["active_items"] == (5 if phase=="before" else 4)
        if phase == "before":
            with engine.begin() as connection:
                connection.execute(text("UPDATE objects SET transfer_progress_bytes=800,transfer_rate_mbps=7.25 "
                    "WHERE wave_id=:id AND state='TRANSFERRING'"), {"id": wave_id})
                connection.execute(text("UPDATE transfer_queue_items SET state='SUCCEEDED',preemption_successor_item_id=NULL "
                    "WHERE wave_id=:id AND object_id IN (SELECT id FROM objects WHERE state='TRANSFERRED')"), {"id": wave_id})
            settle(engine)


def test_retry_becomes_eligible_by_budgeted_clock_work_not_an_http_read(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    seed(factory, project, source, fixed)
    settle(engine)
    panels.configure_reader(engine, "transfer-queue", project, promote=True)
    advanced = fixed+timedelta(hours=1, seconds=20)
    monkeypatch.setattr(rm, "now", lambda: advanced)
    monkeypatch.setattr(main, "utcnow", lambda: advanced)
    with factory() as session:
        before = main.transfer_queue(session=session, project_id=project)
    assert before["continuous_lane"]["next_decision"]["priority_score"] == 10
    assert "QUEUE_ELIGIBILITY_LAG" in before["read_model"]["reason_codes"]
    settle(engine)
    with factory() as session:
        after = main.transfer_queue(session=session, project_id=project)
    assert after["continuous_lane"]["next_decision"]["priority_score"] == 100
    assert "QUEUE_ELIGIBILITY_LAG" not in after["read_model"]["reason_codes"]


def test_stall_is_detected_by_sparse_deadline_without_progress_or_browser_recalculation(fixture, monkeypatch):
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(rm, "now", lambda: fixed)
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    seed(factory, project, source, fixed)
    with factory() as session:
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.state == "TRANSFERRING"))
        obj.transfer_progress_at = fixed-timedelta(minutes=9)
        session.commit()
    settle(engine)
    panels.configure_reader(engine, "transfer-queue", project, promote=True)
    advanced = fixed+timedelta(minutes=2)
    monkeypatch.setattr(rm, "now", lambda: advanced)
    monkeypatch.setattr(main, "utcnow", lambda: advanced)
    with factory() as session:
        before = main.transfer_queue(session=session, project_id=project)
    assert before["continuous_lane"]["stalled_items"] == 0
    assert "TIMING_LAG" in before["read_model"]["reason_codes"]
    settle(engine)
    with factory() as session:
        after = main.transfer_queue(session=session, project_id=project)
    assert after["continuous_lane"]["stalled_items"] == 1
    assert after["continuous_lane"]["stalled"][0]["stalled_seconds"] == 11*60
    assert "TIMING_LAG" not in after["read_model"]["reason_codes"]


def test_v152_rebuilds_only_active_positions_in_bounded_pages():
    import json
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app import production_migrations as migrations, console_queue_index as queue
    engine = create_engine("sqlite+pysqlite:///:memory:")
    migrations.migrate(engine, main.Base.metadata)
    factory = sessionmaker(bind=engine)
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        project = main.MigrationProject(name="Tier migration")
        session.add(project); session.flush()
        source = main.Source(name="tier-source", s3_bucket="aws", destination_bucket="oci",
            aws_region="us-east-1", migration_project_id=project.id)
        session.add(source); session.flush()
        project_id, source_id = project.id, source.id
    rm.start_bootstrap(engine)
    seed(factory, project_id, source_id, rm.now())
    settle(engine)
    with engine.begin() as c:
        tenant = rm.state(c)["tenant_id"]
        c.execute(text("DELETE FROM raijin_schema_revisions WHERE version>=152"))
        c.execute(delete(rm.cells).where(rm.cells.c.dimension.like("lane-tier:%")))
        for row in c.execute(select(rm.ledger).where(rm.ledger.c.entity_type=="transfer_queue_items")).mappings().all():
            payload = json.loads(row["payload_json"])
            payload.pop("lane_tier", None)
            c.execute(update(rm.ledger).where(rm.ledger.c.entity_type=="transfer_queue_items",
                rm.ledger.c.entity_id==row["entity_id"]).values(payload_json=rm.dumps(payload)))
    migrations.migrate(engine, main.Base.metadata)
    with engine.begin() as c:
        assert c.scalar(select(rm.facts.checkpoint.c.done).where(
            rm.facts.checkpoint.c.entity_type==queue.TIER_REPLAY)) is False
        assert rm.facts.replay(c, tenant, 2)==2
        assert c.scalar(select(rm.facts.checkpoint.c.cursor_id).where(
            rm.facts.checkpoint.c.entity_type==queue.TIER_REPLAY))==2
    settle(engine)
    with engine.connect() as c:
        lane = rm.published_payload(c, "ui/transfer-queue", 0)["continuous_lane"]
        assert lane["tier_totals"]["retry"] == {"GLACIER":{"objects":1,"bytes":1004}}
        assert lane["tier_totals"]["available"] == {"GLACIER":{"objects":1,"bytes":1003}}


def test_v25_upgrade_replays_queue_inputs_without_startup_backlog_queries(fixture, monkeypatch):
    import json
    from app import console_flight_live_inputs
    from app import production_migrations as migrations, console_read_facts as facts, console_queue_index as queue
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    seed(factory, project, source, fixed)
    with factory() as session:
        expected = jsonable_encoder(main.transfer_queue(session=session, project_id=project))
    settle(engine)
    with engine.begin() as connection:
        # The current fixture seeds v148 live evidence. A pre-v28 database
        # cannot contain those unreceipted tables; production rejects them.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 28):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)"),
                {"v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        for row in connection.execute(select(rm.ledger)).mappings().all():
            payload = json.loads(row["payload_json"])
            payload.pop("queue_version", None)
            if row["entity_type"] == "transfer_queue_items":
                for field in ("lane_tier", "object_id", "project_id", "priority_score", "priority_band", "available_at",
                    "retry_at", "lease_expires_at", "last_dispatched_at", "handoff", "fact_expires_at"):
                    payload.pop(field, None)
            if row["entity_type"] == "tasks":
                payload.pop("fact_requested_at", None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == row["entity_type"],
                rm.ledger.c.entity_id == row["entity_id"]).values(payload_json=rm.dumps(payload)))
        for row in connection.execute(select(rm.cells)).mappings().all():
            predicate = (rm.cells.c.scope_type == row["scope_type"], rm.cells.c.scope_id == row["scope_id"],
                         rm.cells.c.dimension == row["dimension"])
            if row["scope_type"] == "queue-project" or row["dimension"].startswith(("priority:", "lane-tier:")):
                connection.execute(delete(rm.cells).where(*predicate))
            elif row["dimension"].startswith("queue:"):
                values = json.loads(row["metrics_json"]); values.pop("handoff", None)
                connection.execute(update(rm.cells).where(*predicate).values(metrics_json=rm.dumps(values)))
        connection.execute(delete(queue.positions))
        connection.execute(delete(facts.facts).where(facts.facts.c.entity_type.in_([
            "transferring_objects", "transfer_stall_clocks", "queue_tasks_running_transfer", "queue_tasks_running",
            "queue_tasks_ready", "wave_state_events", "positive_lane_measurements"])))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/transfer-queue"))
        for table in (rm.bootstrap, facts.checkpoint):
            connection.execute(delete(table).where(table.c.entity_type.in_(rm.QUEUE_CAPTURE_TABLES)))
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type.in_(rm.QUEUE_CAPTURE_TABLES)))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(sql.startswith("select") and marker in sql for sql in statements
                   for marker in ("from objects", "from transfer_queue_items"))
    with engine.connect() as connection:
        assert not facts.ready(connection, rm.state(connection)["tenant_id"])
    settle(engine)
    with engine.connect() as connection:
        actual = rm.published_payload(connection, "ui/transfer-queue", project)
    actual.pop("read_model")
    assert_contract(actual, expected)


def test_inconsistent_queue_source_preserves_snapshot_instead_of_wrong_project_totals(fixture, monkeypatch):
    from app import console_read_facts as facts
    engine, factory, project, source = fixture
    fixed = rm.now()
    monkeypatch.setattr(main, "utcnow", lambda: fixed)
    seed(factory, project, source, fixed)
    settle(engine)
    panels.configure_reader(engine, "transfer-queue", project, promote=True)
    with factory() as session:
        before = main.transfer_queue(session=session, project_id=project)
        another = main.Source(name="another", s3_bucket="another", aws_region="sa-east-1",
            destination_bucket="another", migration_project_id=project)
        session.add(another); session.flush()
        item = session.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.state == "READY"))
        item.source_id = another.id  # Deliberately inconsistent with its Wave.
        session.commit()
    settle(engine)
    with factory() as session:
        after = main.transfer_queue(session=session, project_id=project)
    assert after["continuous_lane"] == before["continuous_lane"]
    assert after["read_model"]["availability"] == "STALE"
    assert "PANEL_BUILD_ERROR" in after["read_model"]["reason_codes"]
    with engine.connect() as connection:
        assert connection.execute(select(rm.changes)).first() is None
        assert connection.execute(select(facts.panel_jobs.c.error_code).where(
            facts.panel_jobs.c.family == "transfer-queue", facts.panel_jobs.c.scope_id == project)).scalar_one() == "ProjectionUnavailable"


@pytest.mark.parametrize("project_id", [0, -1, 99999])
def test_invalid_project_cannot_become_the_global_queue_when_reader_is_promoted(fixture, project_id):
    engine, factory, _, _ = fixture
    panels.configure_reader(engine, "transfer-queue", 0, promote=True)
    for operational in (False, True):
        with factory() as session, pytest.raises(HTTPException) as failure:
            main.transfer_queue(session=session, project_id=project_id, operational=operational)
        assert failure.value.status_code == 404
