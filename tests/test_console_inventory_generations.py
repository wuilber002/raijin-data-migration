"""Last-complete membership stays coherent while the next inventory changes."""

from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_read_models as rm
from app import console_inventory_generations as inv
from test_console_read_models import settle
from test_console_read_models_integration import fixture


def executive(engine, project):
    with engine.connect() as connection:
        return rm.published_payload(connection, "executive", project)


def begin_discovery(engine, source):
    with engine.begin() as connection:
        connection.execute(text("UPDATE sources SET status='DISCOVERING', discovery_completed_at=NULL, "
            "discovery_requested_at=:at WHERE id=:id"), {"at": datetime.now(timezone.utc), "id": source})


def finish_discovery(engine, source, generation=2):
    with engine.begin() as connection:
        connection.execute(text("UPDATE sources SET status='DISCOVERED', discovery_completed_at=:at, "
            "discovery_generation=:generation WHERE id=:id"),
            {"at": datetime.now(timezone.utc), "generation": generation, "id": source})


def add_object(engine, source, identity=9, size=8000):
    from app.main import ObjectRecord
    with engine.begin() as connection:
        # ORM defaults are needed, but no provider/discovery workflow runs.
        from sqlalchemy.orm import Session
        with Session(bind=connection) as session:
            session.add(ObjectRecord(id=identity, source_id=source, object_key=f"new-{identity}",
                size_bytes=size, storage_class="STANDARD", state="TRANSFERRED"))
            session.flush()


def test_rediscovery_preserves_last_complete_and_live_oci_for_its_members(fixture):
    engine, _, project, source = fixture
    before = executive(engine, project)
    generation = before["sources"][0]["inventory_generation"]
    assert before["total_size_bytes"] == 2000
    begin_discovery(engine, source)
    add_object(engine, source)  # Already confirmed, but not in the published generation.
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED' WHERE object_key='waiting'"))
    settle(engine)
    during = executive(engine, project)
    assert during["total_files"] == 3
    assert during["total_size_bytes"] == during["total_oci_size_bytes"] == 2000
    assert during["total_copied_percentage"] == 100
    row = during["sources"][0]
    assert row["inventory_generation"] == generation
    assert row["inventory_status"] == "COMPLETE"
    assert row["partial_inventory"]["is_rediscovery"] is True
    assert row["partial_inventory"]["totals"]["bytes"] == 10000
    finish_discovery(engine, source)
    settle(engine)
    after = executive(engine, project)
    assert after["total_files"] == 4
    assert after["total_size_bytes"] == after["total_oci_size_bytes"] == 10000
    assert after["sources"][0]["inventory_generation"] != generation


def test_same_size_but_changed_revision_never_confirms_old_generation(fixture):
    engine, _, project, source = fixture
    begin_discovery(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET etag='new-content', state='TRANSFERRED' WHERE object_key='waiting'"))
    settle(engine)
    during = executive(engine, project)
    assert during["total_oci_size_bytes"] == 1500
    assert during["total_copied_percentage"] == 75
    finish_discovery(engine, source)
    settle(engine)
    assert executive(engine, project)["total_oci_size_bytes"] == 2000


def test_modified_size_does_not_change_denominator_or_inherit_coverage(fixture):
    engine, _, project, source = fixture
    begin_discovery(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=9000,state='TRANSFERRED',storage_class='STANDARD' "
            "WHERE object_key='waiting'"))
    settle(engine)
    before = executive(engine, project)
    assert before["total_size_bytes"] == 2000
    assert before["total_oci_size_bytes"] == 1500
    finish_discovery(engine, source)
    settle(engine)
    assert executive(engine, project)["total_size_bytes"] == 10500


def test_explicit_invalidation_of_same_revision_removes_coverage(fixture):
    engine, _, project, source = fixture
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='FAILED' WHERE object_key='copied'"))
    settle(engine)
    payload = executive(engine, project)
    assert payload["total_oci_size_bytes"] == 500
    assert payload["total_size_bytes"] == 2000
    assert payload["sources"][0]["source_last_transfer_unix_timestamp"] > 0


def test_supersession_and_deletion_keep_old_inventory_and_confirmation_evidence(fixture):
    engine, _, project, source = fixture
    begin_discovery(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET is_current_revision=false WHERE object_key='copied'"))
        connection.execute(text("DELETE FROM objects WHERE object_key='adopted'"))
    settle(engine)
    before = executive(engine, project)
    assert before["total_files"] == 3 and before["total_oci_files"] == 2
    finish_discovery(engine, source)
    settle(engine)
    after = executive(engine, project)
    assert after["total_files"] == 1 and after["total_oci_files"] == 0


def test_failed_discovery_keeps_last_complete_forever_until_a_new_completion(fixture):
    engine, _, project, source = fixture
    begin_discovery(engine, source)
    add_object(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE sources SET status='DISCOVERY_FAILED' WHERE id=:id"), {"id": source})
    settle(engine)
    assert executive(engine, project)["total_size_bytes"] == 2000
    for _ in range(3):
        rm.consume(engine)
    assert executive(engine, project)["total_size_bytes"] == 2000


def test_no_complete_generation_at_activation_is_unknown_not_partial_promoted(fixture):
    engine, _, project, source = fixture
    # Isolate a fresh installation while discovery is in progress. The object
    # ledger can contain lots of rows; none is proof of a historical completion.
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        for table in (inv.members, inv.generations, inv.heads, inv.checkpoint, inv.live):
            connection.execute(delete(table))
    begin_discovery(engine, source)
    settle(engine)
    payload = executive(engine, project)
    assert payload["inventory_available"] is False
    assert payload["total_files"] is None and payload["total_oci_size_bytes"] is None
    assert payload["sources"][0]["partial_inventory"]["totals"]["objects"] == 3
    finish_discovery(engine, source)
    settle(engine)
    assert executive(engine, project)["total_files"] == 3


def start_small_rebuild(engine, source):
    begin_discovery(engine, source)
    add_object(engine, source)
    finish_discovery(engine, source)
    # Drain outbox, but do not give the inventory builder any member budget.
    for _ in range(10):
        with engine.connect() as connection:
            if connection.execute(select(rm.changes.c.entity_id).limit(1)).first() is None:
                break
        rm.consume(engine, batch_size=1)
    rm.consume(engine, batch_size=1)
    with engine.connect() as connection:
        head = connection.execute(select(inv.heads).where(inv.heads.c.source_id == source)).mappings().one()
        assert head["building_generation"] is not None
        return dict(head)


def test_rebuild_is_resumable_and_never_exposes_half_a_generation(fixture):
    engine, _, project, source = fixture
    before = executive(engine, project)
    head = start_small_rebuild(engine, source)
    assert executive(engine, project)["total_size_bytes"] == before["total_size_bytes"]
    rm.suspend(engine)
    assert rm.consume(engine)["state"] == "SUSPENDED"
    assert executive(engine, project)["total_size_bytes"] == 2000
    rm.suspend(engine, resume=True)
    settle(engine)
    after = executive(engine, project)
    assert after["total_size_bytes"] == 10000
    assert after["sources"][0]["inventory_generation"] == head["building_generation"]


def test_new_discovery_cancels_incomplete_builder_but_keeps_previous_published(fixture):
    engine, _, project, source = fixture
    head = start_small_rebuild(engine, source)
    begin_discovery(engine, source)
    settle(engine)
    assert executive(engine, project)["total_size_bytes"] == 2000
    with engine.connect() as connection:
        active = connection.execute(select(inv.heads).where(inv.heads.c.source_id == source)).mappings().one()
        assert active["building_generation"] is None
        assert active["active_generation"] == head["active_generation"]
    finish_discovery(engine, source, generation=3)
    settle(engine)
    assert executive(engine, project)["total_size_bytes"] == 10000


def test_failure_at_pointer_publication_rolls_back_members_cursor_and_all_snapshots(fixture, monkeypatch):
    engine, _, project, source = fixture
    start_small_rebuild(engine, source)
    before = executive(engine, project)
    original = rm._publish_projects
    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic publication failure")
    monkeypatch.setattr(rm, "_publish_projects", fail)
    with pytest.raises(RuntimeError, match="Synthetic"):
        rm.consume(engine)
    assert executive(engine, project)["total_size_bytes"] == before["total_size_bytes"]
    monkeypatch.setattr(rm, "_publish_projects", original)
    settle(engine)
    assert executive(engine, project)["total_size_bytes"] == 10000


def test_building_members_follow_concurrent_new_ids_updates_and_deletes(fixture):
    engine, _, project, source = fixture
    start_small_rebuild(engine, source)
    rm.consume(engine, batch_size=3)  # Cursor reaches 9; next insert is below it.
    # Includes an ID below a potentially advanced keyset cursor.
    add_object(engine, source, identity=4, size=7)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM objects WHERE object_key='adopted'"))
        connection.execute(text("UPDATE objects SET size_bytes=4 WHERE object_key='copied'"))
    settle(engine)
    payload = executive(engine, project)
    assert payload["total_files"] == 4
    assert payload["total_size_bytes"] == 8511
    assert payload["total_oci_size_bytes"] == 8011


def test_project_reads_use_only_snapshots_even_during_generation_build(fixture):
    engine, _, project, source = fixture
    start_small_rebuild(engine, source)
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert executive(engine, project)["total_size_bytes"] == 2000
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("from objects" in sql or "from console_inventory_members" in sql
                   or "from console_inventory_live" in sql or "count(" in sql for sql in statements)
    assert not any(sql.lstrip().startswith(("insert", "update", "delete")) for sql in statements)


def test_known_empty_generation_is_zero_not_unknown(fixture):
    engine, _, project, source = fixture
    begin_discovery(engine, source)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM objects"))
    finish_discovery(engine, source)
    settle(engine)
    payload = executive(engine, project)
    assert payload["inventory_available"] is True
    assert payload["total_files"] == payload["total_oci_files"] == payload["total_size_bytes"] == 0
    assert payload["total_copied_percentage"] == 0


def test_v20_existing_ledger_upgrades_in_batches_without_scanning_raw_inventory(fixture):
    engine, _, project, source = fixture
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        for table in (inv.members, inv.generations, inv.heads, inv.checkpoint, inv.live):
            connection.execute(delete(table))
        for identity, raw in list(connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type == "objects"))):
            payload = json.loads(raw)
            payload.pop("i")
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == tenant,
                rm.ledger.c.entity_type == "objects", rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(payload)))
        connection.execute(update(rm.snapshots).values(contract_version=1))
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        settle(engine)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    payload = executive(engine, project)
    assert payload["total_files"] == 3 and payload["total_copied_percentage"] == 75
    raw_reads = [sql for sql in statements if "from objects" in sql]
    assert raw_reads and all("where id in" in sql for sql in raw_reads)


def test_unit_member_budget_is_shared_not_added_to_full_outbox_batch(fixture):
    engine, _, _, source = fixture
    start_small_rebuild(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='RESTORED' WHERE object_key='waiting'"))
    result = rm.consume(engine, batch_size=1)
    assert result["processed"] == 1
    assert result["inventory_processed"] == 0


def test_explicit_rebuild_cancel_and_resume_keep_last_complete_and_live_coverage(fixture):
    engine, _, project, source = fixture
    generation = executive(engine, project)["sources"][0]["inventory_generation"]
    requested = inv.configure_rebuild(engine, source)
    assert requested["inventory_scanned"] is False
    rm.consume(engine, batch_size=1)
    rm.consume(engine, batch_size=1)
    inv.configure_rebuild(engine, source, cancel=True)
    settle(engine)
    cancelled = executive(engine, project)
    assert cancelled["sources"][0]["inventory_generation"] == generation
    assert cancelled["sources"][0]["partial_inventory"]["consolidation_paused"] is True
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED' WHERE object_key='waiting'"))
    settle(engine)
    assert executive(engine, project)["total_copied_percentage"] == 100
    inv.configure_rebuild(engine, source)
    settle(engine)
    after = executive(engine, project)
    assert after["sources"][0]["inventory_generation"] != generation
    assert after["sources"][0]["partial_inventory"]["consolidation_paused"] is False
    assert after["total_copied_percentage"] == 100


def test_rebuild_request_is_idempotent_and_cannot_publish_partial_inventory(fixture):
    engine, _, _, source = fixture
    inv.configure_rebuild(engine, source)
    rm.consume(engine, batch_size=1)
    rm.consume(engine, batch_size=1)
    with engine.connect() as connection:
        building = connection.execute(select(inv.heads.c.building_generation)).scalar_one()
    inv.configure_rebuild(engine, source)
    with engine.connect() as connection:
        assert connection.execute(select(inv.heads.c.building_generation)).scalar_one() == building
    begin_discovery(engine, source)
    with pytest.raises(rm.ProjectionUnavailable, match="inventário completo"):
        inv.configure_rebuild(engine, source)


def test_rebuild_request_never_scans_objects_or_projection_members(fixture):
    engine, _, _, source = fixture
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        inv.configure_rebuild(engine, source)
        inv.configure_rebuild(engine, source, cancel=True)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("from objects" in sql or "from console_inventory_live" in sql or
                   "from console_inventory_members" in sql or "count(" in sql for sql in statements)


def test_busy_source_does_not_starve_other_completed_source(fixture):
    engine, factory, project, source = fixture
    from app.main import Source
    with factory() as session:
        other = Source(name="Other", s3_bucket="other",aws_region="sa-east-1",destination_bucket="other",
            migration_project_id=project,status="DISCOVERED",discovery_completed_at=datetime.now(timezone.utc))
        session.add(other)
        session.commit()
        other_id = other.id
    settle(engine)
    inv.configure_rebuild(engine, source)
    inv.configure_rebuild(engine, other_id)
    # Directly leave one source's outbox pending; a fair source cursor must
    # still let the other ready scope complete on the following attempt.
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        rm.enqueue(connection, {"tenant_id": tenant}, "sources", source)
        connection.execute(update(rm.changes).values(source_id=source))
        first = inv.advance(connection, tenant, 10)
        second = inv.advance(connection, tenant, 10)
        assert first["processed"] == 0
        assert second["touched"] == {other_id}


def test_revision_identity_normalizes_instants_and_never_stores_names():
    row = {name: None for name in rm.OBJECT_FIELDS}
    row.update(source_id=1, size_bytes=123, object_key="private-key", etag="etag-proof",version_id="version-proof",
        last_modified="2026-12-02T12:00:00Z", destination_object_key="private-route")
    first = rm._encode_payload("objects", row)
    row["last_modified"] = datetime(2026, 12, 2, 9, tzinfo=timezone(timedelta(hours=-3)))
    second = rm._encode_payload("objects", row)
    assert first["i"] == second["i"]
    encoded = rm.dumps(first)
    assert not any(secret in encoded for secret in ("private-key", "etag-proof", "version-proof", "private-route"))
    row["object_key"] = "different-key"
    assert rm._encode_payload("objects", row)["i"] != first["i"]


def test_generation_keeps_byte_totals_exact_above_javascript_integer_precision(fixture):
    engine, _, project, source = fixture
    large = 2**53 + 1
    begin_discovery(engine, source)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=:size WHERE object_key='copied'"), {"size": large})
    finish_discovery(engine, source)
    settle(engine)
    payload = executive(engine, project)
    assert payload["total_size_bytes"] == large + 1000
    assert payload["total_oci_size_bytes"] == large + 500


def test_retired_members_are_deleted_in_bounded_batches(fixture):
    engine, _, _, source = fixture
    begin_discovery(engine, source)
    finish_discovery(engine, source)
    rm.consume(engine, batch_size=1)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        assert inv.advance(connection, tenant, 100)["processed"] == 3
        retired = connection.execute(select(inv.generations.c.generation).where(inv.generations.c.state == "RETIRED")).scalar_one()
        assert inv.collect(connection, tenant, 1) == 1
        remaining = list(connection.execute(select(inv.members.c.object_id).where(inv.members.c.generation == retired)).scalars())
        assert len(remaining) == 2
        assert inv.collect(connection, tenant, 10) == 2
        assert connection.execute(select(inv.generations).where(inv.generations.c.generation == retired)).first() is None
