"""Projection semantics and read-only contracts; PostgreSQL races are separate."""

from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import create_engine, event, select, text, update

from app import console_read_models as rm, maintenance


def test_private_queue_equivalence_requires_full_packet_and_same_owner():
    kind = 'transfer_queue_items'
    signal = dict(entity_type=kind, entity_id=7, bootstrap=False,
                  source_id=3, previous_source_id=3)
    row = dict(id=7, source_id=3, object_id=2, wave_id=5, size_bytes=10,
               state='READY', priority_score=25, available_at=rm.now(),
               retry_at=None, restore_expires_at=None)
    payload = rm._encode_payload(kind, row)
    previous = {(kind, 7): rm.dumps(payload)}
    assert rm._unchanged_ready(signal, payload, previous)
    for change in (dict(bootstrap=True), dict(source_id=4),
                   dict(previous_source_id=None), dict(previous_source_id=4)):
        assert not rm._unchanged_ready({**signal, **change}, payload, previous)
    for change in (dict(priority_score=26), dict(restore_expires_at=rm.now()),
                   dict(object_id=4), dict(size_bytes=11), dict(wave_id=9)):
        candidate = rm._encode_payload(kind, {**row, **change})
        assert not rm._unchanged_ready(signal, candidate, previous)
    for change in (dict(t='FAILED'), dict(t='LEASED'), dict(retry_at='pending'),
                   dict(board_queue_input=None), dict(queue_owner_mismatch=True)):
        candidate = {**payload, **change}
        assert not rm._unchanged_ready(signal, candidate, {(kind, 7): rm.dumps(candidate)})
    assert not rm._unchanged_ready(signal, None, previous)
    assert not rm._unchanged_ready(signal, payload, {})


def test_mixed_page_preserves_ledger_without_requeueing_panels_for_identical_signal():
    kind = 'transfer_queue_items'
    payload = rm._encode_payload(kind, dict(id=7, source_id=3, object_id=2, wave_id=5,
        size_bytes=10, state='READY', priority_score=25, available_at=rm.now(),
        retry_at=None, restore_expires_at=None))
    batch = dict(previous={(kind, 7): rm.dumps(payload)}, ledger={}, deltas={},
                 panel_scopes={'copy_checkpoint': {('source', 3)}}, identical_ready={(kind, 7)})
    current = dict(tenant_id=1)
    assert not rm._apply(None, current, kind, 7, payload, batch)
    assert batch['ledger'] == {(kind, 7): payload}
    assert batch['panel_scopes'] == {'copy_checkpoint': {('source', 3)}}
    rm._apply(None, current, kind, 8, {**payload, 't': 'FAILED'}, batch)
    assert None in batch['panel_scopes']
    assert (kind, 8) in batch['ledger']


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -float("inf")])
def test_projection_serializer_rejects_non_finite_numbers(invalid):
    with pytest.raises(ValueError):
        rm.dumps({"rate": invalid})


@pytest.fixture
def engine():
    db = create_engine("sqlite+pysqlite:///:memory:")
    with db.begin() as connection:
        connection.execute(text("""CREATE TABLE objects (
          id INTEGER PRIMARY KEY, source_id BIGINT NOT NULL, wave_id BIGINT,
          size_bytes BIGINT, state TEXT, is_current_revision BOOLEAN,
          storage_class TEXT, archive_status TEXT, delivery_integrity_status TEXT,
          transferred_at TIMESTAMP, restored_at TIMESTAMP, restore_requested_at TIMESTAMP,
          transfer_progress_bytes BIGINT, transfer_rate_mbps FLOAT, transfer_elapsed_seconds FLOAT)"""))
        connection.execute(text("CREATE TABLE sources (id INTEGER PRIMARY KEY)"))
        connection.execute(text("CREATE TABLE waves (id INTEGER PRIMARY KEY)"))
        connection.execute(text("""CREATE TABLE transfer_queue_items (
          id INTEGER PRIMARY KEY, source_id BIGINT, wave_id BIGINT, size_bytes BIGINT, state TEXT,
          object_id BIGINT)"""))
        maintenance.metadata.create_all(connection)
        maintenance.locked_control(connection)
        rm.install(connection)
    yield db
    db.dispose()


def test_private_pending_hint_requires_whole_page_and_never_acknowledges(engine, monkeypatch):
    kind = 'transfer_queue_items'
    current = dict(tenant_id='private', capture_tenant_id='capture')
    now = rm.now()
    signal = dict(tenant_id='capture', entity_type=kind, entity_id=7, bootstrap=False,
                  source_id=3, previous_source_id=3, queued_at=now, changed_at=now)
    row = dict(id=7, source_id=3, object_id=2, wave_id=5, size_bytes=10, state='READY',
               priority_score=25, available_at=now, retry_at=None, restore_expires_at=None)
    packet = rm._encode_payload(kind, row)
    packets = {(kind, 7): packet}
    monkeypatch.setattr(rm, '_payloads', lambda connection, rows: packets)
    with engine.begin() as connection:
        assert rm._flight_pending_cost(connection, current, 4) == 0
        connection.execute(rm.changes.insert().values(**signal))
        assert rm._flight_pending_cost(connection, current, 0) is None
        assert rm._flight_pending_cost(connection, current, 4) is None
        connection.execute(rm.ledger.insert().values(tenant_id='private',
            entity_type=kind, entity_id=7, payload_json=rm.dumps(packet)))
        assert rm._flight_pending_cost(connection, current, 1) == 1
        packets[(kind, 7)] = rm._encode_payload(kind, dict(row, priority_score=26))
        assert rm._flight_pending_cost(connection, current, 4) is None
        packets[(kind, 7)] = packet
        connection.execute(rm.changes.insert().values(**dict(signal, tenant_id='private')))
        assert rm._flight_pending_cost(connection, current, 1) is None
        assert rm._flight_pending_cost(connection, current, 4) is None
        connection.execute(update(rm.changes).where(rm.changes.c.tenant_id=='private')
                           .values(entity_type='objects'))
        assert rm._flight_pending_cost(connection, current, 4) is None
        assert len(connection.execute(select(rm.changes)).all()) == 2


def obj(connection, identity=1, source=1, size=1024, state="DISCOVERED", current=True, transferred=None):
    connection.execute(text("""INSERT INTO objects
      (id,source_id,wave_id,size_bytes,state,is_current_revision,storage_class,transferred_at)
      VALUES(:id,:source,10,:size,:state,:current,'STANDARD',:transferred)"""),
      dict(id=identity,source=source,size=size,state=state,current=current,transferred=transferred))


def settle(db, *, max_turns=100):
    for _ in range(max_turns):
        result = rm.consume(db, batch_size=10)
        with db.connect() as connection:
            queued = connection.execute(select(rm.changes.c.entity_id).limit(1)).first()
        if result["state"] == "SHADOW" and not queued and not any(result.get(name) for name in (
                "inventory_pending", "facts_pending", "panels_pending", 'cost_publication_pending', 'completion_geometry_pending',
                'completion_membership_pending', 'completion_queue_pending')):
            return
    pytest.fail("Projection did not settle")


def snapshot(db, source=1):
    with db.connect() as connection:
        return rm.read_snapshot(connection, "source", source)


def test_projection_health_checks_all_guards_in_one_read(engine):
    rm.start_bootstrap(engine)
    settle(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        tenant = current['tenant_id']
        statements = []
        def capture(_conn, _cursor, sql, *_args):
            statements.append(sql)
        event.listen(connection, 'before_cursor_execute', capture)
        assert rm.projection_health(connection, current, None)['availability'] == 'AVAILABLE'
        assert len(statements) == 1
        connection.execute(rm.facts.checkpoint.delete().where(rm.facts.checkpoint.c.tenant_id == tenant))
        connection.execute(rm.membership.checkpoint.update().where(
            rm.membership.checkpoint.c.tenant_id == tenant).values(ready=False))
        connection.execute(rm.transfer_evidence.bootstrap.delete())
        statements.clear()
        health = rm.projection_health(connection, current, rm.now() - timedelta(seconds=20))
        assert len(statements) == 1
        assert health['availability'] == 'STALE'
        assert health['reason_codes'] == ['CHANGE_LAG', 'FACTS_UPGRADE_PENDING',
                                          'MEMBERSHIP_UPGRADE_PENDING', 'TRANSFER_HISTORY_UPGRADE_PENDING']
        with rm.generation_context.candidate():
            assert rm.projection_health(connection, current, None)['reason_codes'] == [
                'FACTS_UPGRADE_PENDING', 'MEMBERSHIP_UPGRADE_PENDING']
        statements.clear()
        incomplete = rm.projection_health(connection, dict(current, baseline_complete=False), None)
        assert incomplete['availability'] == 'PREPARING' and not statements


def test_projection_health_needs_both_history_owners_after_cutover(engine):
    rm.start_bootstrap(engine)
    settle(engine)
    with engine.begin() as connection:
        current = dict(rm.state(connection), capture_tenant_id='original')
        table = rm.transfer_evidence.bootstrap
        def pending():
            return 'TRANSFER_HISTORY_UPGRADE_PENDING' in rm.projection_health(
                connection, current, None)['reason_codes']
        connection.execute(table.insert().values(capture_tenant_id='original',
            input_tenant_id='original', cursor_source_id=0, done=True))
        assert pending()
        connection.execute(table.insert().values(capture_tenant_id='original',
            input_tenant_id=current['tenant_id'], cursor_source_id=0, done=True))
        assert not pending()
        connection.execute(table.update().where(table.c.input_tenant_id == 'original').values(done=False))
        assert pending()


def test_producer_can_defer_only_return_diagnostics_after_publication(engine):
    rm.start_bootstrap(engine)
    settle(engine)
    normal=rm.consume(engine, batch_size=10)
    assert normal['state']=='SHADOW'
    assert 'inventory_pending' in normal and 'pending_checks' in normal['preparation_timing']['sql_calls']
    with engine.begin() as connection:
        obj(connection, identity=71, size=2048)
    for _ in range(30):
        result=rm.consume(engine, batch_size=10, defer_pending_diagnostics=True)
        assert result['pending_checks_deferred'] is True
        assert 'inventory_pending' not in result
        assert 'pending_checks' not in result['preparation_timing']['sql_calls']
        view=snapshot(engine)
        if view['payload'] and view['payload']['totals']['objects']==1:
            break
    else:
        pytest.fail('Deferred diagnostics must not prevent publication')
    assert view['payload']['totals']['bytes']==2048
    assert result['preparation_lane'] is None


def test_install_is_disabled_idempotent_and_does_not_scan_objects(engine):
    queries = []
    with engine.begin() as connection:
        obj(connection)
        assert connection.execute(select(rm.changes)).first() is None
        assert rm.state(connection)["baseline_complete"] is False
        tenant = rm.state(connection)["tenant_id"]
    def capture(_connection, _cursor, sql, *_args):
        queries.append(sql)
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with engine.begin() as connection:
            rm.install(connection)
            assert rm.state(connection)["tenant_id"] == tenant
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("select " in sql.lower() and " from objects" in sql.lower() for sql in queries)


def test_uninitialized_status_does_not_seed_and_boolean_default_is_false(engine):
    with engine.begin() as connection:
        connection.execute(rm.control.delete())
        result = rm.status_report(connection)
        assert result["state"] == "UNINITIALIZED"
        assert connection.execute(select(rm.control)).first() is None
        connection.execute(rm.control.insert().values(id=1, tenant_id="local-fixture", capture_enabled=False,
            state="OFF",generation="test",version=0,updated_at=rm.now()))
        assert rm.state(connection)["baseline_complete"] is False


def test_global_bootstrap_seeks_each_page_without_column_reflection(engine, monkeypatch):
    with engine.begin() as connection:
        for identity in range(1, 4):
            obj(connection, identity=identity)
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        # Other bootstrap tables may sort before objects and have empty pages.
        connection.execute(update(rm.bootstrap).where(
            rm.bootstrap.c.entity_type != 'objects').values(enumerated=True))
        monkeypatch.setattr(rm, 'inspect', lambda *_: pytest.fail('unnecessary schema reflection'))
        assert rm._enumerate(connection, current, 2) == 2
        assert rm._enumerate(connection, current, 2) == 1
        assert sorted(connection.scalars(select(rm.changes.c.entity_id).where(
            rm.changes.c.entity_type=='objects'))) == [1, 2, 3]


def test_bootstrap_is_explicit_resumable_and_not_restarted_by_repeating_start(engine):
    with engine.begin() as connection:
        for identity in range(1, 26):
            obj(connection, identity=identity)
    assert snapshot(engine)["availability"] == "PREPARING"
    rm.start_bootstrap(engine)
    rm.consume(engine, batch_size=3)
    with engine.connect() as connection:
        before = list(connection.execute(select(rm.bootstrap)).mappings())
    rm.start_bootstrap(engine)
    with engine.connect() as connection:
        assert list(connection.execute(select(rm.bootstrap)).mappings()) == before
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 25


def test_changes_are_transactional_coalesced_and_idempotent(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
        connection.execute(text("UPDATE objects SET state='TRANSFERRED' WHERE id=1"))
        connection.execute(text("UPDATE objects SET state='VERIFIED' WHERE id=1"))
        assert len(connection.execute(select(rm.changes).where(rm.changes.c.entity_type == "objects")).all()) == 1
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["confirmed_objects"] == 1
    with engine.begin() as connection:
        rm.enqueue(connection, rm.state(connection), "objects", 1)
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1
    published = snapshot(engine)
    with engine.begin() as connection:
        rm.enqueue(connection, rm.state(connection), "objects", 1)
    settle(engine)
    assert snapshot(engine)["version"] == published["version"]
    assert snapshot(engine)["computed_at"] == published["computed_at"]
    connection = engine.connect()
    transaction = connection.begin()
    obj(connection, identity=2)
    transaction.rollback()
    connection.close()
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1


def test_primary_key_change_compensates_original_identity(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET id=20 WHERE id=1"))
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1
    with engine.connect() as connection:
        assert connection.execute(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.entity_type == "objects")).scalars().all() == [20]


def test_suspend_preserves_changes_resume_does_not_hide_last_valid_snapshot(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    rm.suspend(engine)
    with engine.begin() as connection:
        obj(connection, identity=2)
    assert rm.consume(engine)["state"] == "SUSPENDED"
    assert snapshot(engine)["availability"] == "STALE"
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1
    assert rm.suspend(engine, resume=True)["state"] == "SHADOW"
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 2


def test_suspending_first_bootstrap_does_not_expose_an_incomplete_baseline(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    rm.consume(engine, batch_size=1)
    rm.suspend(engine)
    assert snapshot(engine)["availability"] == "PREPARING"
    assert snapshot(engine)["payload"] is None
    rm.suspend(engine, resume=True)
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1


def test_updates_deletes_membership_and_revision_invalidation_compensate(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET source_id=2,wave_id=20,state='PRESENT_IN_DESTINATION' WHERE id=1"))
    settle(engine)
    assert not snapshot(engine)["payload"]["totals"].get("objects", 0)
    assert snapshot(engine, 2)["payload"]["totals"]["confirmed_objects"] == 1
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET is_current_revision=false WHERE id=1"))
    settle(engine)
    assert not snapshot(engine, 2)["payload"]["totals"].get("objects", 0)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM objects WHERE id=1"))
    settle(engine)
    with engine.connect() as connection:
        assert connection.execute(select(rm.ledger)).first() is None
        assert connection.execute(select(rm.cells)).first() is None


def test_exact_bytes_above_float_integer_precision_and_small_objects(engine):
    huge = 2**53 + 1
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection, size=huge)
        obj(connection, identity=2, size=1)
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["bytes"] == huge + 1


def test_last_transfer_is_success_evidence_not_generation_or_adoption_time(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection, state="PRESENT_IN_DESTINATION")
    settle(engine)
    assert snapshot(engine)["payload"]["last_transfer_unix"] is None
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED',transferred_at='2026-12-02 03:05:00' WHERE id=1"))
    settle(engine)
    expected = int(datetime(2026, 12, 2, 3, 5, tzinfo=timezone.utc).timestamp())
    assert snapshot(engine)["payload"]["last_transfer_unix"] == expected
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='DISCOVERED',transferred_at=NULL WHERE id=1"))
        obj(connection, identity=2, transferred="2026-12-01 01:00:00", state="TRANSFERRED")
    settle(engine)
    assert snapshot(engine)["payload"]["last_transfer_unix"] == expected


def test_read_never_touches_inventory_or_enqueues_and_keeps_quiet_snapshot_fresh(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    with engine.begin() as connection:
        connection.execute(update(rm.snapshots).values(computed_at=datetime(2020, 1, 1)))
    queries = []
    def capture(_connection, _cursor, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert snapshot(engine)["availability"] == "AVAILABLE"
        assert snapshot(engine, 2)["payload"] is None
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("from objects" in sql or "from transfer_queue_items" in sql for sql in queries)
    assert not any(sql.lstrip().startswith(("insert", "update", "delete")) for sql in queries)


@pytest.mark.parametrize("alter,reason", [
    ({"contract_version": 999}, "UNSUPPORTED_CONTRACT"),
    ({"generation": "different-generation"}, "GENERATION_MISMATCH"),
    ({"version": 2**40}, "INVALID_REVISION"),
    ({"version": -1}, "INVALID_REVISION"),
    ({"payload_json": '{"PRIVATE_TOKEN":'}, "INVALID_PAYLOAD"),
    ({"payload_json": "[]"}, "INVALID_PAYLOAD"),
    ({"payload_json": '{"rate":NaN}'}, "INVALID_PAYLOAD"),
    ({"payload_json": '{"rate":Infinity}'}, "INVALID_PAYLOAD"),
    ({"payload_json": '{"rate":1e400}'}, "INVALID_PAYLOAD"),
])
def test_incompatible_snapshot_is_explicit_error_without_fallback_or_data_leak(engine, alter, reason):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    with engine.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == "source").values(**alter))
    result = snapshot(engine)
    assert result["availability"] == "ERROR" and result["payload"] is None
    assert result["reason_codes"] == [reason]
    with engine.connect() as connection, pytest.raises(rm.ProjectionUnavailable) as failure:
        rm.published_payload(connection, "source", 1)
    assert "PRIVATE_TOKEN" not in str(failure.value)


def test_disabled_capture_does_not_announce_last_snapshot_as_current(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
    settle(engine)
    with engine.begin() as connection:
        connection.execute(update(rm.control).values(capture_enabled=False))
    result = snapshot(engine)
    assert result["availability"] == "STALE"
    assert result["payload"]["totals"]["objects"] == 1
    assert result["reason_codes"] == ["CAPTURE_DISABLED"]


def test_status_is_bounded_read_only_and_distinguishes_sample_from_exact_count(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        current = rm.state(connection)
        for identity in range(1, 75):
            rm.enqueue(connection, current, "objects", identity)
        connection.execute(update(rm.changes).values(queued_at=rm.now() - timedelta(seconds=20)))
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with engine.connect() as connection:
            result = rm.status_report(connection)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert result["pending"]["count_lower_bound"] == 21
    assert result["pending"]["more"] is True
    assert len(result["pending"]["items"]) == 20
    assert "CHANGE_LAG" in result["reason_codes"]
    assert "BASELINE_NOT_COMPLETE" in result["reason_codes"]
    assert not any("count(" in sql or "from objects" in sql or "from transfer_queue_items" in sql for sql in queries)
    assert not any(sql.lstrip().startswith(("insert", "update", "delete")) for sql in queries)


def test_status_ignores_other_tenant_changes_and_reader_flags(engine):
    with engine.begin() as connection:
        connection.execute(rm.changes.insert().values(tenant_id="other",entity_type="objects",entity_id=99,
            bootstrap=False,queued_at=rm.now()-timedelta(days=1),changed_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id="other",route="executive",scope_id=999,
            enabled=True,verified_version=1,verified_at=rm.now()))
    with engine.connect() as connection:
        result = rm.status_report(connection)
    assert result["pending"]["count_lower_bound"] == 0
    assert result["lag_seconds"] == 0
    assert result["readers"] == []


def test_maintenance_blocks_consolidation_without_consuming_changes(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        obj(connection)
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=True))
    assert rm.consume(engine)["state"] == "PAUSED"
    with engine.begin() as connection:
        assert connection.execute(select(rm.changes)).first() is not None
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False))
    settle(engine)
    assert snapshot(engine)["payload"]["totals"]["objects"] == 1


def test_queue_state_changes_and_delete_are_incremental(engine):
    rm.start_bootstrap(engine)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO transfer_queue_items VALUES(1,1,10,500,'READY',1)"))
    settle(engine)
    assert snapshot(engine)["payload"]["queue"]["READY"] == {"objects": 1, "bytes": 500}
    with engine.begin() as connection:
        connection.execute(text("UPDATE transfer_queue_items SET state='LEASED' WHERE id=1"))
    settle(engine)
    assert snapshot(engine)["payload"]["queue"] == {"LEASED": {"objects": 1, "bytes": 500}}


def test_tenant_filter_cannot_read_another_installations_snapshot(engine):
    with engine.begin() as connection:
        connection.execute(rm.snapshots.insert().values(
            tenant_id="another-tenant", scope_type="source", scope_id=1,
            contract_version=1, generation="x", version=1, payload_json=json.dumps({"private": True}), computed_at=rm.now()))
    assert snapshot(engine)["payload"] is None


def test_same_payload_must_be_republished_when_contract_version_changes(engine):
    with engine.begin() as connection:
        current = rm.state(connection)
        rm._store(connection, current, "executive", 1, 0, {"total_files": 0})
        connection.execute(update(rm.snapshots).values(contract_version=1))
        rm._store(connection, current, "executive", 1, 0, {"total_files": 0})
        assert connection.execute(select(rm.snapshots.c.contract_version)).scalar_one() == rm.CONTRACT_VERSION
