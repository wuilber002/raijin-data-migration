"""Opt-in real PostgreSQL projection races, isolated to a loopback test DB."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
import os
from threading import Event
import time
import uuid

import pytest
from sqlalchemy import create_engine, event, select, text
from sqlalchemy.engine import make_url

from app import console_read_models as rm, maintenance
from test_console_read_models import obj, settle, snapshot


@pytest.fixture
def postgres(monkeypatch):
    raw = os.getenv("RAIJIN_TEST_POSTGRES_URL")
    if not raw:
        pytest.skip("Set RAIJIN_TEST_POSTGRES_URL for isolated projection races")
    url = make_url(raw)
    assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test"
    schema = "read_models_test_" + uuid.uuid4().hex[:12]
    # Advisory keys are database-wide, whereas these fixtures isolate schemas.
    # Parallel local test processes must not contend with each other's pilot.
    monkeypatch.setattr(rm, "LOCK_ID", uuid.uuid4().int % (2**63))
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    try:
        with engine.begin() as connection:
            connection.execute(text("""CREATE TABLE objects (
              id BIGINT PRIMARY KEY, source_id BIGINT NOT NULL, wave_id BIGINT,
              size_bytes BIGINT, state TEXT, is_current_revision BOOLEAN,
              storage_class TEXT, archive_status TEXT, delivery_integrity_status TEXT,
              transferred_at TIMESTAMPTZ, restored_at TIMESTAMPTZ, restore_requested_at TIMESTAMPTZ,
              transfer_progress_bytes BIGINT, transfer_rate_mbps FLOAT, transfer_elapsed_seconds FLOAT)"""))
            connection.execute(text("CREATE TABLE sources (id BIGINT PRIMARY KEY)"))
            connection.execute(text("CREATE TABLE waves (id BIGINT PRIMARY KEY)"))
            connection.execute(text("""CREATE TABLE transfer_queue_items (
              id BIGINT PRIMARY KEY,source_id BIGINT,wave_id BIGINT,size_bytes BIGINT,state TEXT)"""))
            maintenance.metadata.create_all(connection)
            maintenance.locked_control(connection)
            rm.install(connection)
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def test_panel_watch_checks_live_contract_and_heartbeat_in_read_only_transaction(postgres):
    from pathlib import Path
    import runpy
    scripts = Path(__file__).parents[1] / 'scripts'
    summary = runpy.run_path(str(scripts / 'summarize-panel-wait.py'))
    assert summary['CONTRACT_VERSION'] == rm.CONTRACT_VERSION
    watch = (scripts / 'measure-panel-wait.sql').read_text()
    sql = 'WITH panels' + watch.split('WITH panels', 1)[1].split('\\watch', 1)[0]
    with postgres.begin() as connection:
        control = rm.state(connection)
        for family in summary['FAMILIES']:
            rm._store(connection, control, 'ui/' + family, 0, control['version'], {})
    with postgres.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        rows = connection.execute(text(sql)).mappings().all()
        assert {row['family'] for row in rows} == set(summary['FAMILIES'])
        assert len(rows) == 6
        for row in rows:
            assert len(row) == 14 and row['contract_version'] == rm.CONTRACT_VERSION
            assert row['same_generation'] and row['heartbeat_age_s'] >= 0
            assert not row['control_ready']  # Installing the test schema does not start Kei.


def test_late_commit_below_bootstrap_cursor_is_not_lost(postgres):
    rm.start_bootstrap(postgres)
    delayed = postgres.connect()
    transaction = delayed.begin()
    try:
        obj(delayed, identity=1)
        with postgres.begin() as connection:
            obj(connection, identity=2)
        settle(postgres)
        assert snapshot(postgres)["payload"]["totals"]["objects"] == 1
        transaction.commit()
        with postgres.connect() as connection:
            assert rm.membership.blocked(connection, rm.state(connection)["tenant_id"], [1])
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 2
    with postgres.connect() as connection:
        assert not rm.membership.blocked(connection, rm.state(connection)["tenant_id"], [1])


def test_outbox_delete_holds_capture_row_until_commit_but_does_not_lose_writer(postgres):
    """A consumer's row lock can delay a writer; its event must survive."""
    from sqlalchemy.exc import DBAPIError
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        connection.execute(text('INSERT INTO waves (id) VALUES (19)'))
        tenant = rm.state(connection)['tenant_id']
    consumer = postgres.connect()
    transaction = consumer.begin()
    try:
        removed = consumer.execute(text('''DELETE FROM console_read_changes
            WHERE tenant_id=:tenant AND entity_type='waves' AND entity_id=19'''),
            {'tenant': tenant})
        assert removed.rowcount == 1
        with pytest.raises(DBAPIError) as error:
            with postgres.begin() as writer:
                writer.execute(text("SET LOCAL lock_timeout='200ms'"))
                writer.execute(text('UPDATE waves SET id=id WHERE id=19'))
        assert getattr(error.value.orig, 'sqlstate', None) == '55P03'
        transaction.commit()
        with postgres.begin() as writer:
            writer.execute(text('UPDATE waves SET id=id WHERE id=19'))
            assert writer.execute(text('''SELECT count(*) FROM console_read_changes
                WHERE tenant_id=:tenant AND entity_type='waves' AND entity_id=19'''),
                {'tenant': tenant}).scalar_one() == 1
    finally:
        if transaction.is_active:
            transaction.rollback()
        consumer.close()


def test_real_consumer_holds_capture_lock_until_commit(postgres):
    """Exercise the actual consumer's capture SELECT and a racing writer."""
    from sqlalchemy.exc import DBAPIError
    rm.start_bootstrap(postgres)
    settle(postgres)
    with postgres.begin() as connection:
        connection.execute(text('INSERT INTO waves (id) VALUES (19)'))
        tenant = rm.state(connection)['tenant_id']
    locked, release = Event(), Event()

    def hold_consumer(_conn, _cursor, statement, _params, _context, _many):
        if 'console_read_changes' in statement and 'FOR UPDATE SKIP LOCKED' in statement:
            locked.set()
            if not release.wait(15):
                raise TimeoutError('consumer was not released')

    event.listen(postgres, 'after_cursor_execute', hold_consumer)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(rm.consume, postgres, batch_size=10, budget_seconds=2)
            try:
                assert locked.wait(15), 'consumer did not select the capture page'
                with pytest.raises(DBAPIError) as error:
                    with postgres.begin() as writer:
                        writer.execute(text("SET LOCAL lock_timeout='200ms'"))
                        writer.execute(text('UPDATE waves SET id=id WHERE id=19'))
                assert getattr(error.value.orig, 'sqlstate', None) == '55P03'
            finally:
                release.set()
            result = future.result(timeout=30)
            assert result['preparation_timing']['capture_lock_upper_bound_seconds'] >= .2
    finally:
        event.remove(postgres, 'after_cursor_execute', hold_consumer)
    with postgres.begin() as writer:
        writer.execute(text('UPDATE waves SET id=id WHERE id=19'))
        assert writer.execute(text('''SELECT count(*) FROM console_read_changes
            WHERE tenant_id=:tenant AND entity_type='waves' AND entity_id=19'''),
            {'tenant': tenant}).scalar_one() == 1


def test_capture_lock_measurement_closes_on_rollback(postgres):
    from app import console_capture_namespace, console_preparation_timing
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        connection.execute(text('INSERT INTO waves (id) VALUES (19)'))
        current = rm.state(connection)
    with console_preparation_timing.capture() as trace:
        with pytest.raises(RuntimeError, match='forced rollback'):
            with rm.projection_transaction(postgres) as connection:
                assert console_capture_namespace.fetch(connection, current, 10)
                raise RuntimeError('forced rollback')
        measurement=trace.snapshot(outcome='FAILED')
    assert console_preparation_timing.valid(measurement)
    assert measurement['capture_lock_upper_bound_seconds'] >= 0
    with postgres.connect() as connection:
        assert connection.execute(text('''SELECT count(*) FROM console_read_changes
            WHERE tenant_id=:tenant AND entity_type='waves' AND entity_id=19'''),
            {'tenant': current['tenant_id']}).scalar_one() == 1


def test_deferred_return_diagnostics_keep_postgres_capture_and_publication(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    with postgres.begin() as connection:
        obj(connection, identity=71, size=2048)
    for _ in range(30):
        result=rm.consume(postgres, batch_size=10, defer_pending_diagnostics=True)
        assert result['pending_checks_deferred'] is True
        assert 'inventory_pending' not in result
        assert 'pending_checks' not in result['preparation_timing']['sql_calls']
        view=snapshot(postgres)
        if view['payload'] and view['payload']['totals']['objects']==1:
            break
    else:
        pytest.fail('Deferred diagnostics must not prevent PostgreSQL publication')
    assert view['payload']['totals']['bytes']==2048
    with postgres.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=4096 WHERE id=71'))
    settle(postgres)
    assert snapshot(postgres)['payload']['totals']['bytes']==4096
    normal=rm.consume(postgres, batch_size=10)
    assert 'inventory_pending' in normal
    assert 'pending_checks' in normal['preparation_timing']['sql_calls']


def test_postgres_membership_tracks_structural_changes_but_not_plain_progress(postgres):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection)
    settle(postgres)
    with postgres.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(text("UPDATE objects SET transfer_progress_bytes=5 WHERE id=1"))
        assert not rm.membership.blocked(connection, tenant, [1])
        connection.execute(text("UPDATE objects SET source_id=2 WHERE id=1"))
        connection.execute(text("UPDATE objects SET source_id=3,transfer_progress_bytes=6 WHERE id=1"))
        assert rm.membership.blocked(connection, tenant, [1])
        assert rm.membership.blocked(connection, tenant, [3])
        assert not rm.membership.blocked(connection, tenant, [2])
    settle(postgres)
    with postgres.connect() as connection:
        assert connection.execute(select(rm.membership.pending)).first() is None
        assert snapshot(postgres, source=3)["payload"]["totals"]["objects"] == 1


def test_old_repeatable_read_writer_uses_membership_capture_installed_after_its_snapshot(postgres, monkeypatch):
    # Model the v26 trigger, then install the new empty tables and trigger
    # while an older transaction already has a database snapshot.
    original = rm.membership.postgres_trigger
    monkeypatch.setattr(rm.membership, "postgres_trigger", lambda _names: "")
    with postgres.begin() as connection:
        rm.install(connection, entities=("objects",))
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection, identity=2)
    settle(postgres)
    with postgres.begin() as connection:
        rm.membership.metadata.drop_all(connection)
    writer = postgres.connect().execution_options(isolation_level="REPEATABLE READ")
    transaction = writer.begin()
    try:
        writer.execute(text("SELECT state FROM console_read_control WHERE id=1")).scalar_one()
        monkeypatch.setattr(rm.membership, "postgres_trigger", original)
        with postgres.begin() as connection:
            connection.execute(text("SET LOCAL lock_timeout='1s'"))
            rm.install(connection, entities=("objects",))
        obj(writer, identity=1)
        transaction.commit()
        with postgres.connect() as connection:
            assert connection.execute(select(rm.membership.pending.c.source_id).where(
                rm.membership.pending.c.entity_id == 1)).scalar_one() == 1
    finally:
        if transaction.is_active:
            transaction.rollback()
        writer.close()
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 2


def test_derived_queue_candidate_seeks_its_ordered_index_without_a_sort(postgres):
    from app import console_queue_index as queue
    with postgres.begin() as connection:
        connection.execute(text("INSERT INTO console_queue_positions "
            "(tenant_id,entity_id,source_id,wave_id,object_id,state,size_bytes,priority_score,priority_band,"
            "expires_unknown,eligible,available_at) SELECT 'plan',number,1,2,number,'READY',100,number%100,"
            "'NORMAL',true,true,CURRENT_TIMESTAMP FROM generate_series(1,10000) AS number"))
        connection.execute(text("ANALYZE console_queue_positions"))
        statement = queue.candidate_statement("plan", 2)
        sql = str(statement.compile(dialect=connection.dialect, compile_kwargs={"literal_binds": True}))
        plan = "\n".join(connection.execute(text("EXPLAIN (COSTS OFF) "+sql)).scalars())
        assert "ix_console_queue_candidate" in plan and "Sort" not in plan and "Seq Scan" not in plan
        assert queue.candidate(connection, "plan", 2)["priority_score"] == 99


def test_same_object_restore_expiry_and_stall_deadline_coalesce_safely(postgres, monkeypatch):
    from datetime import timedelta
    from app import console_read_facts as facts
    fixed = rm.now()
    monkeypatch.setattr(rm, "now", lambda: fixed)
    with postgres.begin() as connection:
        connection.execute(text("ALTER TABLE objects ADD COLUMN restore_expires_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE objects ADD COLUMN transfer_progress_at TIMESTAMPTZ"))
        obj(connection, state="TRANSFERRING")
        connection.execute(text("UPDATE objects SET restore_requested_at=:requested,restore_expires_at=:expiry,"
            "transfer_progress_at=:progress"), {"requested": fixed-timedelta(hours=1),
            "expiry": fixed+timedelta(minutes=1), "progress": fixed-timedelta(minutes=9)})
    rm.start_bootstrap(postgres)
    settle(postgres)
    advanced = fixed+timedelta(minutes=2)
    monkeypatch.setattr(rm, "now", lambda: advanced)
    settle(postgres)
    with postgres.connect() as connection:
        assert connection.execute(select(rm.changes)).first() is None
        assert facts.oldest_due(connection, rm.state(connection)["tenant_id"], advanced) is None
    assert rm.consume(postgres)["processed"] == 0


def test_postgres_diagnostics_are_bounded_and_never_scan_inventory(postgres):
    with postgres.connect() as connection:
        assert rm.state(connection)["baseline_complete"] is False
        assert rm.status_report(connection)["availability"] == "PREPARING"
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        for identity in range(1, 75):
            obj(connection, identity=identity)
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(postgres, "before_cursor_execute", capture)
    try:
        with postgres.connect() as connection:
            report = rm.status_report(connection)
    finally:
        event.remove(postgres, "before_cursor_execute", capture)
    assert report["pending"]["count_lower_bound"] == 21
    assert report["pending"]["more"] is True
    assert not any("count(" in sql or "from objects" in sql or "from transfer_queue_items" in sql for sql in statements)
    assert rm.consume_if_enabled(postgres, batch_size=1, budget_seconds=.1)["processed"] == 1
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 74


def test_postgres_rejects_snapshot_from_another_contract_generation(postgres):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection)
    settle(postgres)
    with postgres.begin() as connection:
        connection.execute(rm.snapshots.update().values(contract_version=999,generation="incompatible"))
    result = snapshot(postgres)
    assert result["availability"] == "ERROR" and result["payload"] is None
    assert result["reason_codes"] == ["UNSUPPORTED_CONTRACT", "GENERATION_MISMATCH"]


def test_publication_sse_is_promoted_commit_only_and_idempotent(postgres):
    import json
    import psycopg
    url = make_url(os.environ["RAIJIN_TEST_POSTGRES_URL"]).set(drivername="postgresql")
    with psycopg.connect(url.render_as_string(hide_password=False), autocommit=True) as listener:
        listener.execute("LISTEN raijin_console_change")
        def receive():
            return [json.loads(item.payload) for item in listener.notifies(timeout=.15, stop_after=1)]
        with postgres.begin() as connection:
            control = rm.state(connection)
            rm._store(connection, control, "ui/waves", 1, 1, {"items": []})
        assert receive() == []  # Shadow publication cannot amplify legacy reads.
        with postgres.begin() as connection:
            connection.execute(rm.routes.insert().values(tenant_id=control["tenant_id"], route="waves",
                scope_id=1, enabled=True, verified_version=1, verified_at=rm.now()))
        with postgres.connect() as connection:
            transaction = connection.begin()
            rm._store(connection, control, "ui/waves", 1, 2, {"items": [{"id": 64}]})
            assert receive() == []
            transaction.rollback()
        assert receive() == []
        with postgres.begin() as connection:
            rm._store(connection, control, "ui/waves", 1, 3, {"items": [{"id": 64}]})
            assert receive() == []
        assert receive() == [{"kind": "CONSOLE_PROJECTION_PUBLISHED", "family": "waves", "version": 3,
            "source_id": 1, "wave_id": None, "migration_project_id": None, "topics": ["waves"]}]
        with postgres.begin() as connection:
            rm._store(connection, control, "ui/waves", 1, 4, {"items": [{"id": 64}]})
        assert receive() == []  # An unchanged payload does not churn notifications.


def test_scoped_capture_handles_an_old_repeatable_read_writer_without_foreign_inventory(postgres):
    with postgres.begin() as connection:
        connection.execute(text("ALTER TABLE sources ADD COLUMN migration_project_id BIGINT"))
        connection.execute(text("ALTER TABLE waves ADD COLUMN source_id BIGINT"))
        connection.execute(text("ALTER TABLE objects ADD COLUMN object_key TEXT NOT NULL DEFAULT ''"))
        connection.execute(text("CREATE INDEX scoped_object_cursor ON objects(source_id,object_key,id)"))
        connection.execute(text("CREATE INDEX scoped_queue_cursor ON transfer_queue_items(wave_id,state,id)"))
        connection.execute(text("INSERT INTO sources VALUES (1,11),(2,22)"))
        connection.execute(text("INSERT INTO waves VALUES (10,1),(20,2)"))
        obj(connection, identity=10, source=1)
        connection.execute(text("UPDATE objects SET object_key='last' WHERE id=10"))
    delayed = postgres.connect().execution_options(isolation_level="REPEATABLE READ")
    transaction = delayed.begin()
    try:
        delayed.execute(text("SELECT capture_enabled FROM console_read_control WHERE id=1"))
        rm.start_bootstrap(postgres, source_id=1)
        settle(postgres)
        obj(delayed, identity=1, source=1)
        obj(delayed, identity=2, source=2)
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    with postgres.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "objects")).scalars().all() == [1]
        function = connection.execute(text("SELECT pg_get_functiondef('console_capture_objects()'::regprocedure)")).scalar_one()
        assert "owner_source IN (1)" in function
        assert "console_read_activation" not in function
        connection.execute(text("SET LOCAL enable_seqscan=off"))
        plan = " ".join(connection.execute(text("EXPLAIN (COSTS OFF) SELECT id,object_key FROM objects "
            "WHERE source_id=1 AND (object_key,id)>('',0) ORDER BY object_key,id LIMIT 10")).scalars())
        assert "scoped_object_cursor" in plan and "Sort" not in plan
        assert rm.scopes.covers_project(connection, 11)
        assert not rm.scopes.covers_reader(connection, "discovery-queue", 0)
        # A frozen one-source pilot cannot cover this growing project.
        # Roll back the synthetic sources when this connection closes.
        connection.execute(text("INSERT INTO sources (id,migration_project_id) "
                                "SELECT n,11 FROM generate_series(3,10002) AS n"))
        assert not rm.scopes.covers_project(connection, 11)
    settle(postgres)
    with postgres.connect() as connection:
        assert rm.published_payload(connection, "source", 1)["totals"]["objects"] == 2
        assert connection.execute(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.entity_type == "objects", rm.ledger.c.entity_id == 2)).first() is None


def test_nullable_event_owner_is_resolved_without_capturing_foreign_explicit_sources(postgres):
    with postgres.begin() as connection:
        connection.execute(text("ALTER TABLE sources ADD COLUMN migration_project_id BIGINT"))
        connection.execute(text("ALTER TABLE waves ADD COLUMN source_id BIGINT"))
        connection.execute(text("ALTER TABLE objects ADD COLUMN object_key TEXT NOT NULL DEFAULT ''"))
        connection.execute(text("CREATE INDEX event_pilot_object_cursor ON objects(source_id,object_key,id)"))
        connection.execute(text("CREATE INDEX event_pilot_queue_cursor ON transfer_queue_items(wave_id,state,id)"))
        connection.execute(text("INSERT INTO sources VALUES (1,11),(2,22)"))
        connection.execute(text("INSERT INTO waves VALUES (10,1),(20,2)"))
        connection.execute(text("CREATE TABLE events (id BIGINT PRIMARY KEY,source_id BIGINT,wave_id BIGINT,kind TEXT,created_at TIMESTAMPTZ)"))
        connection.execute(text("INSERT INTO events VALUES (1,NULL,10,'INTEGRITY_VERIFICATION_COMPLETED',now()),"
            "(2,2,20,'INTEGRITY_VERIFICATION_COMPLETED',now()),(3,NULL,20,'INTEGRITY_VERIFICATION_COMPLETED',now())"))
        rm.install(connection, entities=("events",))
    rm.start_bootstrap(postgres, source_id=1); settle(postgres)
    with postgres.begin() as connection:
        assert connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == "events")).scalars().all() == [1]
        connection.execute(text("INSERT INTO events VALUES (4,NULL,10,'INTEGRITY_VERIFICATION_COMPLETED',now()),"
            "(5,2,20,'INTEGRITY_VERIFICATION_COMPLETED',now()),(6,NULL,20,'INTEGRITY_VERIFICATION_COMPLETED',now())"))
        assert set(connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "events")).scalars()) == {4, 6}
    settle(postgres)
    with postgres.connect() as connection:
        assert set(connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == "events")).scalars()) == {1, 4}


def test_initial_activation_waits_for_old_writer_and_captures_its_committed_row(postgres):
    delayed = postgres.connect()
    transaction = delayed.begin()
    starting = Event()
    def activate():
        starting.set()
        return rm.start_bootstrap(postgres)
    try:
        obj(delayed)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(activate)
            assert starting.wait(2)
            with pytest.raises(FutureTimeoutError):
                future.result(timeout=.1)
            transaction.commit()
            assert future.result(timeout=5)["capture_enabled"] is True
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 1


def test_repeatable_read_writer_started_before_activation_cannot_bypass_capture(postgres):
    delayed = postgres.connect().execution_options(isolation_level="REPEATABLE READ")
    transaction = delayed.begin()
    try:
        assert rm.state(delayed)["capture_enabled"] is False
        rm.start_bootstrap(postgres)
        settle(postgres)
        obj(delayed)
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    with postgres.connect() as connection:
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == "objects")).first()
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 1


def test_off_has_disabled_triggers_and_activation_timeout_is_atomic(postgres):
    with postgres.connect() as connection:
        assert connection.execute(text("SELECT tgenabled FROM pg_trigger WHERE tgrelid='objects'::regclass AND tgname='console_capture'")).scalar_one() == "D"
    delayed = postgres.connect()
    transaction = delayed.begin()
    try:
        obj(delayed)
        with pytest.raises(Exception):
            rm.start_bootstrap(postgres)
        with postgres.connect() as connection:
            assert rm.state(connection)["state"] == "OFF"
            assert connection.execute(select(rm.bootstrap)).first() is None
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    rm.start_bootstrap(postgres)
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 1


def test_producer_waiting_on_claim_is_requeued_after_consumer_delete(postgres, monkeypatch):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection)
    settle(postgres)
    with postgres.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED' WHERE id=1"))
    captured, release = Event(), Event()
    original = rm._apply

    def pause(connection, current, kind, identity, payload, batch=None):
        result = original(connection, current, kind, identity, payload, batch)
        captured.set()
        assert release.wait(5)
        return result

    def producer():
        with postgres.begin() as connection:
            connection.execute(text("UPDATE objects SET state='VERIFIED' WHERE id=1"))

    monkeypatch.setattr(rm, "_apply", pause)
    with ThreadPoolExecutor(max_workers=2) as pool:
        consumer = pool.submit(rm.consume, postgres)
        assert captured.wait(5)
        writer = pool.submit(producer)
        assert not writer.done()
        release.set()
        consumer.result(timeout=10)
        writer.result(timeout=10)
    monkeypatch.setattr(rm, "_apply", original)
    settle(postgres)
    totals = snapshot(postgres)["payload"]["totals"]
    assert totals["objects"] == 1 and totals["verified_objects"] == 1


def test_crash_rolls_back_ack_ledger_cells_and_published_version(postgres, monkeypatch):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection)
    settle(postgres)
    original = snapshot(postgres)
    with postgres.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=2048 WHERE id=1"))
    publish = rm._publish

    def fail(*_args):
        raise RuntimeError("synthetic publication failure")

    monkeypatch.setattr(rm, "_publish", fail)
    with pytest.raises(RuntimeError, match="synthetic"):
        rm.consume(postgres)
    assert snapshot(postgres)["payload"] == original["payload"]
    with postgres.connect() as connection:
        assert connection.execute(select(rm.changes)).first() is not None
        assert connection.execute(select(maintenance.operations)).first() is None
        assert rm.state(connection)["last_error_code"] == "RuntimeError"
        assert rm.state(connection)["consecutive_failures"] == 1
    monkeypatch.setattr(rm, "_publish", publish)
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["bytes"] == 2048


def test_two_consolidators_do_not_apply_the_same_contribution(postgres):
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        for identity in range(1, 31):
            obj(connection, identity=identity)
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: rm.consume(postgres, batch_size=10), range(4)))
    settle(postgres)
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 30


def test_maintenance_waits_for_consolidator_even_when_all_five_roles_are_held(postgres, monkeypatch):
    with postgres.begin() as connection:
        connection.execute(text("CREATE TABLE runtime_settings (id BIGINT PRIMARY KEY,continuous_transfer_drain_requested BOOLEAN,deep_audit_queue_paused BOOLEAN)"))
        connection.execute(text("INSERT INTO runtime_settings VALUES(1,true,false)"))
        connection.execute(text("CREATE TABLE tasks (id BIGINT PRIMARY KEY,state TEXT)"))
        connection.execute(text("CREATE TABLE discovery_jobs (id BIGINT PRIMARY KEY,state TEXT)"))
        rm.install(connection)
    rm.start_bootstrap(postgres)
    with postgres.begin() as connection:
        obj(connection)
    entered, release = Event(), Event()
    original = rm._apply

    def pause(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return original(*args, **kwargs)

    monkeypatch.setattr(rm, "_apply", pause)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(rm.consume, postgres)
        try:
            assert entered.wait(3)
            maintenance.enter(postgres, actor="test", reason="consolidator race")
            for component in maintenance.COMPONENTS:
                assert maintenance.admit(postgres, component, worker=True) is None
            status = maintenance.status(postgres, inspect_work=False)
            assert status["quiescent"] is False
            assert "Execução local: console-consolidator" in status["blockers"]
        finally:
            release.set()
        future.result(timeout=5)
    assert maintenance.status(postgres, inspect_work=False)["quiescent"] is True
    assert rm.consume(postgres)["state"] == "PAUSED"


def test_bootstrap_compensates_update_delete_and_adoption_during_enumeration(postgres):
    with postgres.begin() as connection:
        for identity in range(1, 36):
            obj(connection, identity=identity)
    rm.start_bootstrap(postgres)
    rm.consume(postgres, batch_size=5)
    with postgres.begin() as connection:
        connection.execute(text("DELETE FROM objects WHERE id=2"))
        connection.execute(text("UPDATE objects SET state='PRESENT_IN_DESTINATION' WHERE id BETWEEN 3 AND 7"))
        connection.execute(text("UPDATE objects SET size_bytes=4096 WHERE id=31"))
    settle(postgres)
    totals = snapshot(postgres)["payload"]["totals"]
    assert totals["objects"] == 34
    assert totals["bytes"] == 34 * 1024 + 3072
    assert totals["confirmed_objects"] == 5


def test_100k_bootstrap_and_ten_readers_use_only_persisted_projection(postgres):
    with postgres.begin() as connection:
        connection.execute(text("INSERT INTO sources(id) VALUES(1)"))
        connection.execute(text("""INSERT INTO objects
          (id,source_id,wave_id,size_bytes,state,is_current_revision,storage_class)
          SELECT value,1,10,1024,'DISCOVERED',true,'STANDARD'
          FROM generate_series(1,100000) AS value"""))
    rm.start_bootstrap(postgres)
    started = time.monotonic()
    for _ in range(2000):
        result = rm.consume(postgres, batch_size=1000)
        with postgres.connect() as connection:
            pending = connection.execute(select(rm.changes.c.entity_id).limit(1)).first()
        if result["state"] == "SHADOW" and not pending and not result.get("inventory_pending"):
            break
    else:
        pytest.fail("Bounded bootstrap did not complete")
    elapsed = time.monotonic() - started
    assert snapshot(postgres)["payload"]["totals"]["objects"] == 100000
    observed = []

    def capture(_connection, _cursor, sql, *_args):
        observed.append(sql.lower())

    def reader(_):
        then = time.perf_counter()
        with postgres.connect() as connection:
            result = rm.read_snapshot(connection, "source", 1)
        assert result["payload"]["totals"]["bytes"] == 102400000
        return time.perf_counter() - then

    event.listen(postgres, "before_cursor_execute", capture)
    try:
        single = reader(0)
        with ThreadPoolExecutor(max_workers=10) as pool:
            timings = list(pool.map(reader, range(10)))
    finally:
        event.remove(postgres, "before_cursor_execute", capture)
    assert not any("from objects" in sql or "from transfer_queue_items" in sql for sql in observed)
    assert not any(sql.lstrip().startswith(("insert", "update", "delete")) for sql in observed)
    print(f"100k bootstrap={elapsed:.3f}s, single_reader={single:.4f}s, ten_readers_max={max(timings):.4f}s")
