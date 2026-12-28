"""Dashboard adapter contract; HTTP routing/promotion is a separate gate."""

from datetime import timedelta

from fastapi.encoders import jsonable_encoder
from fastapi import HTTPException
import pytest
from sqlalchemy import delete, event, select, update

from app import main, console_read_models as rm, console_operations_metrics as operations
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


def test_sparse_counts_preserve_last_publication_on_overflow(fixture, monkeypatch):
    from app import console_read_facts as facts, console_queue_index as queue
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    seed(factory, project, source, rm.now())
    settle(engine)
    with engine.connect() as c, rm.panels.building(c, rm.state(c)['tenant_id']) as view:
        assert len(queue.live_leases(view)) == 3
        assert len(facts.live_transfer_ids(view, 'transferring_objects')) == 1
        monkeypatch.setattr(facts, 'LIVE_TRANSFER_LIMIT', 0)
        with pytest.raises(rm.ProjectionUnavailable):
            queue.live_leases(view)
        with pytest.raises(rm.ProjectionUnavailable):
            facts.live_transfer_ids(view, 'transfer_stall_clocks')


def test_sparse_global_panel_roundtrip(pipeline_postgres):
    from concurrent.futures import ThreadPoolExecutor
    from time import perf_counter
    from test_console_transfer_read_model import seed

    engine, factory, project, source = pipeline_postgres
    families = ('operations', 'transfer-queue', 'active-operations', 'discovery-queue',
                'deep-audits', 'observability')
    seed(factory, project, source, rm.now())
    settle(engine)
    for family in families:
        proof = rm.panels.configure_reader(engine, family, 0)
        assert proof['matches'], family
    for family in families:
        assert rm.panels.configure_reader(engine, family, 0, promote=True)['promoted']

    def read(family):
        start = perf_counter()
        with factory() as session:
            assert rm.panels.read(session, family) is not None
        return (perf_counter() - start) * 1000

    with ThreadPoolExecutor(max_workers=5) as pool:
        for family in families:
            times = sorted(pool.map(read, [family] * 40))
            print(f'{family} p95={times[37]:.1f}ms')
    for progress in (600, 700):
        with factory() as session:
            obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'queue-0'))
            obj.transfer_progress_bytes = progress
            obj.transfer_progress_at = rm.now()
            session.commit()
        start = perf_counter()
        settle(engine)
        print(f'checkpoint {progress}: consolidation drained in {perf_counter() - start:.2f}s')
        for family in families:
            assert rm.panels.configure_reader(engine, family, 0)['matches'], family


def compare(engine, factory, project, at):
    with factory() as session:
        expected = main.operations_overview(session=session, project_id=project)
    for key in ("disk", "console_presence"):
        expected.pop(key)
    if project is None:
        assert expected.pop('projects') >= 1
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(" ".join(sql.lower().split()))
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        event.listen(connection, "before_cursor_execute", capture)
        try:
            with rm.panels.at_time(at):
                actual = operations.build(view, project)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
    assert jsonable_encoder(actual) == jsonable_encoder(expected)
    assert not any(marker in sql for sql in queries for marker in (
        "from objects", "join objects", "from transfer_queue_items", "join transfer_queue_items", "from tasks", "join tasks"))
    return actual


def test_activity_dto_matches_global_and_project_reference_including_task_history(fixture, monkeypatch):
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    wave_id = seed(factory, project, source, at)
    with factory() as session:
        session.add_all([
            main.Task(wave_id=wave_id, kind="SUBMIT_BATCH_RESTORE", state="FAILED", failure_count=4, error="past"),
            main.Task(wave_id=wave_id, kind="POLL_RESTORE", state="RUNNING", lease_expires_at=at+timedelta(minutes=1)),
        ])
        session.commit()
    settle(engine)
    compare(engine, factory, None, at)
    result = compare(engine, factory, project, at)
    assert result["tasks"]["HISTORICAL_FAILED"] == 1
    assert result["tasks"]["ACTIONABLE_FAILED"] == 0
    assert result["workers"]["raikou"]["roles"]["restore"]["busy"] == 2  # Seed already has a running poll.


@pytest.mark.parametrize('limit, expected_live', [(0, 2500), (100, 100), (1500, 1500)])
def test_network_policy_matches_legacy_without_zeroing_unlimited_activity(fixture, monkeypatch, limit, expected_live):
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, 'now', lambda: at)
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    seed(factory, project, source, at)
    with factory() as session:
        session.get(main.RuntimeSettings, 1).max_throughput_mbps = limit
        live = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'queue-0'))
        live.transfer_rate_mbps, live.transfer_progress_at = 2500, at
        copied = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'copied'))
        copied.size_bytes, copied.transferred_at = 2_000_000_000, at
        session.commit()
    settle(engine)
    result = compare(engine, factory, project, at)
    assert result['activity']['transfer_live_mbps'] == expected_live
    assert result['activity']['transfer_mbps'] > 0
    assert result['activity']['transfer_limit_mbps'] == limit


def test_object_wave_and_queue_project_ownership_are_not_assumed_identical(fixture, monkeypatch):
    engine, factory, first_project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        project = main.MigrationProject(name="other-project")
        session.add(project); session.flush(); second_project = project.id
        owner = main.Source(name="wave-owner", s3_bucket="owner", aws_region="sa-east-1", destination_bucket="owner",
            migration_project_id=second_project, archived_at=at)
        session.add(owner); session.flush()
        wave = main.Wave(source_id=owner.id, name="cross-owner", status="TRANSFERRING", max_bytes=10**9,
            restore_tier="BULK", restore_days=3)
        session.add(wave); session.flush()
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        obj.wave_id, obj.state, obj.transferred_at = wave.id, "TRANSFERRING", None
        obj.transfer_progress_at, obj.transfer_rate_mbps, obj.transfer_progress_bytes = at, 5.25, 250
        session.add(main.TransferQueueItem(source_id=source, wave_id=wave.id, object_id=obj.id, project_id=first_project,
            state="LEASED", size_bytes=1000, priority_score=1, priority_band="NORMAL", lease_expires_at=at+timedelta(minutes=1)))
        session.add(main.Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state="RUNNING"))
        session.commit()
    settle(engine)
    first = compare(engine, factory, first_project, at)
    assert first["activity"]["transfer_live_mbps"] == 5.25
    assert first["activity"]["active_transfers"] == []
    assert first["workers"]["raiju"]["active"] == 0
    second = compare(engine, factory, second_project, at)
    assert second["activity"]["transfer_live_mbps"] == 0
    assert second["activity"]["active_transfers"][0]["live_mbps"] == 5.25
    assert second["workers"]["raiju"]["active"] == 1
    compare(engine, factory, None, at)


def test_missing_settings_never_seeded_as_a_side_effect_of_build(fixture):
    from app.console_read_models import ProjectionUnavailable
    engine, factory, _project, _source = fixture
    with factory() as session:
        session.delete(session.get(main.RuntimeSettings, 1)); session.commit()
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        with pytest.raises(ProjectionUnavailable, match="não persistida"):
            operations.build(view)
    with factory() as session:
        assert session.get(main.RuntimeSettings, 1) is None


def test_promoted_http_reads_only_published_domain_and_a_small_live_envelope(fixture, monkeypatch):
    engine, factory, project, _source = fixture
    assert rm.panels.configure_reader(engine, "operations", project, promote=True)["matches"]
    assert rm.panels.configure_reader(engine, "operations", 0, promote=True)["matches"]
    sql = []
    def capture(_c, _cur, statement, *_args):
        sql.append(" ".join(statement.lower().split()))
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            result = main.operations_overview(session=session, project_id=project)
            global_result = main.operations_overview(session=session)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert result["objects"] == 3
    assert 'projects' not in result
    assert global_result['projects'] >= 1
    assert global_result['read_model']['availability'] == 'AVAILABLE'
    assert result["disk"]["total"] > 0
    assert result["console_presence"]["active_consoles"] == 0
    counters = [statement for statement in sql if 'from console_presence' in statement]
    assert len(counters) == 2
    assert 'from migration_projects' not in counters[0]
    assert 'from migration_projects' in counters[1]
    assert result["read_model"]["availability"] == "AVAILABLE"
    unexpected = [statement for statement in sql if any(marker in statement for marker in (
        "from objects", "join objects", "from tasks", "from transfer_queue_items", "from console_read_cells",
        "sum(", "max("))]
    assert not unexpected, unexpected
    # Readiness combines scalar probes in one SELECT. Check each probe's
    # projection, ordering and bound, not a LIMIT on a sibling subquery.
    for table, field in (("console_read_facts", "expires_at"), ("console_queue_positions", "retry_at")):
        probes = [statement for statement in sql if f"from {table} " in statement]
        assert probes
        for statement in probes:
            column = f"{table}.{field}"
            assert statement.count(f"from {table} ") == 1
            assert f"select {column} from {table} " in statement
            probe = statement.split(f"from {table} ", 1)[1].split(")", 1)[0]
            order = column if field == "expires_at" else f"{column}, {table}.entity_id"
            assert f"order by {order} limit " in probe
    assert not any(statement.startswith(("insert", "update", "delete")) for statement in sql)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/operations",
            rm.snapshots.c.scope_id == project))
    with factory() as session, pytest.raises(HTTPException) as missing:
        main.operations_overview(session=session, project_id=project)
    assert missing.value.status_code == 503
    with factory() as session, pytest.raises(HTTPException) as unknown:
        main.operations_overview(session=session, project_id=99999)
    assert unknown.value.status_code == 404


def test_rates_age_out_without_browser_and_in_flight_sample_has_its_own_window(fixture, monkeypatch):
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    with factory() as session:
        copied = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        copied.size_bytes = 1_000_000  # Visible after Mbps is rounded to two decimals.
        copied.transferred_at = at-timedelta(seconds=15)
        session.commit()
    settle(engine)
    def read():
        with engine.connect() as connection:
            value = rm.published_payload(connection, "ui/operations", project)
            value.pop("read_model")
        return value
    assert read()["activity"]["transfer_live_mbps"] > 0
    at += timedelta(microseconds=1)
    settle(engine)
    assert read()["activity"]["transfer_live_mbps"] == 0
    assert read()["activity"]["transfer_files"] == 1
    at += timedelta(seconds=285)
    settle(engine)
    assert read()["activity"]["transfer_files"] == 0
    assert read()["objects"] == 3
    compare(engine, factory, project, at)


def test_same_metrics_keep_version_and_asof_time_even_after_a_later_heartbeat(fixture, monkeypatch):
    from app import console_read_facts as facts
    engine, _factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    def snapshot():
        with engine.connect() as connection:
            return rm.read_snapshot(connection, "ui/operations", project)
    before = snapshot()
    at += timedelta(seconds=1)
    with engine.begin() as connection:
        rm.panels.publish(connection, rm.state(connection), {("source", source)}, 999, families={"operations"})
    settle(engine)
    after = snapshot()
    assert before["version"] == after["version"]
    assert before["computed_at"] == after["computed_at"]
    assert before["payload"] == after["payload"]


def test_membership_pending_preserves_complete_operational_wave_denominators(fixture):
    from app import console_read_facts as facts
    engine, factory, project, source = fixture
    before = None
    with engine.connect() as connection:
        before = rm.published_payload(connection, "ui/operations", project)
    with factory() as session:
        wave = main.Wave(source_id=source, name="pending-activity", status="TRANSFERRING", max_bytes=10**9,
            restore_tier="BULK", restore_days=3)
        session.add(wave); session.flush()
        for index in range(20):
            session.add(main.ObjectRecord(source_id=source, wave_id=wave.id, object_key="pending-"+str(index),
                state="WAVE_ASSIGNED", storage_class="STANDARD", size_bytes=10))
        session.commit()
    for _ in range(4):
        rm.consume(engine, batch_size=3)
    with engine.connect() as connection:
        assert rm.membership.panel_blocked(connection, rm.state(connection)["tenant_id"], "operations", project)
        current = rm.published_payload(connection, "ui/operations", project)
    assert current["objects"] == before["objects"]
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/operations", project)["objects"] == 23


def test_fresh_live_sample_expires_without_losing_the_observed_active_wave(fixture, monkeypatch):
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    at = rm.now()
    monkeypatch.setattr(rm, "now", lambda: at)
    monkeypatch.setattr(main, "utcnow", lambda: at)
    seed(factory, project, source, at)
    with factory() as session:
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.transferred_at.is_not(None))):
            obj.transferred_at = at-timedelta(hours=1)
        active = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "queue-0"))
        active.transfer_progress_at, active.transfer_rate_mbps = at-timedelta(seconds=120), 5.25
        session.commit()
    settle(engine)
    def read():
        with engine.connect() as connection:
            return rm.published_payload(connection, "ui/operations", project)["activity"]
    assert read()["transfer_live_mbps"] == 5.25
    at += timedelta(microseconds=1)
    settle(engine)
    assert read()["transfer_live_mbps"] == 0
    assert read()["active_transfers"][0]["live_mbps"] == 5.25
    compare(engine, factory, project, at)


def test_excess_live_wave_identities_preserve_the_complete_snapshot_instead_of_truncation(fixture, monkeypatch):
    from app import console_read_facts as facts
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    seed(factory, project, source, rm.now()); settle(engine)
    rm.panels.configure_reader(engine, "operations", project, promote=True)
    with factory() as session:
        before = main.operations_overview(session=session, project_id=project)
    monkeypatch.setattr(operations, "LIVE_WAVE_LIMIT", 0)
    with engine.begin() as connection:
        rm.panels.publish(connection, rm.state(connection), {("source", source)}, 999, families={"operations"})
    rm.consume(engine); rm.consume(engine)
    with factory() as session:
        after = main.operations_overview(session=session, project_id=project)
    assert after["activity"] == before["activity"]
    assert after["read_model"]["availability"] == "STALE"
    assert "PANEL_BUILD_ERROR" in after["read_model"]["reason_codes"]


def test_schema29_upgrade_seeds_operations_without_scanning_domain(fixture):
    from app import production_migrations as migrations, console_read_facts as facts
    from sqlalchemy import text
    engine, _factory, project, _source = fixture
    with engine.begin() as connection:
        # This isolated historical schema predates the v148 live inputs.
        from app import console_flight_live_inputs
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 32):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES(:v,:d,:c)"), {
                "v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "ui/operations"))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        migrations.migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(marker in statement for statement in statements for marker in (
        "from objects", "from tasks", "from transfer_queue_items", "update objects", "update tasks", "update transfer_queue_items"))
    with engine.connect() as connection:
        # Later additive migrations may require their own codec replay. The
        # invariant here is no startup scan/enqueue of operational history.
        assert connection.execute(select(rm.changes.c.entity_id)).first() is None
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "ui/operations", project)["objects"] == 3


def test_source_cell_preload_uses_one_bounded_query_instead_of_n_metadata_round_trips(fixture):
    engine, factory, project, _source = fixture
    with factory() as session:
        session.add_all(main.Source(name="metrics-"+str(index), s3_bucket="metrics-"+str(index),
            aws_region="sa-east-1", destination_bucket="metrics-"+str(index), migration_project_id=project)
            for index in range(10))
        session.commit()
    # Ten new sources also bootstrap their independent panel families. The
    # reference writer exceeds 100 turns with an empty inbox and SHADOW;
    # allow finite completion without changing any production work budget.
    settle(engine, max_turns=300)
    statements = []
    def capture(_c, _cur, statement, *_args):
        statements.append(" ".join(statement.lower().split()))
    with engine.connect() as connection, rm.panels.building(connection, rm.state(connection)["tenant_id"]) as view:
        event.listen(connection, "before_cursor_execute", capture)
        try:
            result = operations.build(view, project)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
    assert result["sources"] == 11
    assert result["objects"] == 3
    cells = [statement for statement in statements if "from console_read_cells " in statement]
    assert len(cells) == 1
