"""An optimization may skip only inputs a consumer demonstrably does not use."""

import pytest

from app import console_panel_routing as routing
from test_console_read_models_integration import fixture


@pytest.mark.parametrize("changes,expected", [
    ({"p": 10, "v": 5, "e": 2, "last_progress_at": "now"}, "transfer"),
    ({"audit_started_at": "now", "audit_bytes": 10, "audit_mbps": 5}, "audit"),
    ({"audit_bytes": 10, "p": 10}, "mixed"),
    ({"activity_values": {"transfer_files_300": 1}, "activity_expires_at": "later"}, "transfer"),
    ({"activity_version": 1, "activity_values": {}}, None),
    ({"t": "TRANSFERRED", "p": 10}, None),
    ({"b": 500, "p": 10}, None),
    ({"w": 4, "p": 10}, None),
    ({"i": "new hash", "audit_bytes": 10}, None),
    ({"fact_verified_at": "now", "audit_bytes": 10}, None),
    ({"audit_error": True}, None),
    ({"report_v": 1}, 'report'),
    ({"report_v": 1, "report_error": True}, 'report'),
    ({"report_v": 1, "p": 5}, 'transfer'),
    ({"report_v": 1, "audit_bytes": 5}, 'audit'),
    ({"report_v": 1, "t": 'FAILED'}, None),
    # Elapsed transfer time is also an input to source-completion windows.
    ({"p": 10, "completion_input": {"transfer_elapsed_seconds": 20.25}}, None),
    ({"unrecognized_new_field": 1, "p": 10}, None),
    ({}, None),
])
def test_object_progress_whitelist(changes, expected):
    before = {"s": 1, "w": 2, "b": 1000, "c": True, "i": "hash", "t": "TRANSFERRING", "p": 0}
    assert routing.progress_mode("objects", before, {**before, **changes}) == expected


def test_elapsed_time_change_in_completion_packet_is_not_suppressed():
    before = {'s': 1, 'w': 2, 'p': 0,
              'completion_input_version': 1, 'completion_input': {'transfer_elapsed_seconds': 5.0}}
    after = {**before, 'p': 10, 'completion_input': {'transfer_elapsed_seconds': 20.25}}
    assert routing.progress_mode('objects', before, after) is None
    assert routing.progress_mode('objects', before, {**before, 'p': 10}) == 'transfer'


def test_metadata_inserts_deletes_and_unrecognized_queue_changes_are_not_suppressed():
    before = {"t": "RUNNING", "s": 1, "lease_expires_at": "old"}
    assert routing.progress_mode("tasks", before, before) is None
    assert routing.progress_mode("sources", before, {**before, "p": 10}) is None
    assert routing.progress_mode("objects", None, before) is None
    assert routing.progress_mode("objects", before, None) is None
    assert routing.progress_mode("transfer_queue_items", before, {**before, "lease_expires_at": "new"}) == "transfer"
    assert routing.progress_mode("transfer_queue_items", before, {**before, "t": "SUCCEEDED"}) is None


def test_inventory_signature_ignores_throughput_but_not_revision_membership_or_evidence():
    before = {"s": 1, "b": 100, "k": "STANDARD", "t": "TRANSFERRED", "i": "revision", "c": True}
    assert routing.inventory_signature(before) == routing.inventory_signature({**before, "p": 99, "audit_bytes": 100})
    for name, value in (("s", 2), ("b", 200), ("k", "GLACIER"), ("t", "FAILED"), ("i", "changed"), ("c", False)):
        assert routing.inventory_signature(before) != routing.inventory_signature({**before, name: value})
    assert routing.inventory_signature(None) is None


def test_progress_invalidates_only_its_consumers_and_does_not_rewrite_inventory_membership(fixture):
    from sqlalchemy import event, select
    from app import main, console_read_models as rm, console_read_facts as facts
    from test_console_read_models import settle
    from test_console_transfer_read_model import seed
    engine, factory, project, source = fixture
    wave_id = seed(factory, project, source, rm.now())
    with factory() as session:
        session.add(main.Task(wave_id=wave_id, kind="VERIFY_WAVE", state="RUNNING"))
        session.commit()
    settle(engine)
    def versions():
        with engine.connect() as connection:
            return {(scope, identity): version for scope, identity, version in connection.execute(select(
                rm.snapshots.c.scope_type, rm.snapshots.c.scope_id, rm.snapshots.c.version))
                if scope.startswith("ui/") or scope == "executive"}
    for kind in ("transfer", "copy_checkpoint", "audit", "lease"):
        before = versions()
        with factory() as session:
            if kind == "lease":
                from datetime import timedelta
                item = session.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.state == "LEASED"))
                item.lease_expires_at = rm.now()+timedelta(hours=1)
            else:
                obj = session.scalar(select(main.ObjectRecord).where(
                    main.ObjectRecord.object_key == ("queue-1" if kind == "audit" else "queue-0")))
                if kind in ("transfer", "copy_checkpoint"):
                    if kind == "copy_checkpoint":
                        obj.transfer_elapsed_seconds = 20.25
                        obj.transfer_progress_bytes, obj.transfer_rate_mbps = 900, 8.5
                        object_id = obj.id
                    else:
                        obj.transfer_progress_bytes, obj.transfer_rate_mbps = 800, 7.25
                    obj.transfer_progress_at = rm.now()
                else:
                    obj.audit_started_at, obj.audit_progress_bytes, obj.audit_rate_mbps = rm.now(), 400, 5
            session.commit()
        statements = []
        def capture(_c, _cur, sql, *_args):
            statements.append(sql.lower())
        event.listen(engine, "before_cursor_execute", capture)
        try:
            rm.consume(engine)
            with engine.connect() as connection:
                waiting = set(connection.execute(select(facts.panel_jobs.c.family)).scalars())
                if kind == 'copy_checkpoint':
                    import json
                    packet = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
                        rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == object_id)))
                    assert packet['completion_input']['transfer_elapsed_seconds'] == 20.25
                    assert packet['p'] == 900
            expected = "ui/deep-audits" if kind == "audit" else "ui/transfer-queue"
            allowed = {expected[3:]} if kind == "audit" else {expected[3:], "operational-alerts", "operations", "observability", "restore-monitor-wave"}
            if kind == 'copy_checkpoint':
                allowed.update({'source-report', 'source-report-wave'})
                assert 'source-report-wave' in waiting
            assert waiting <= allowed
            settle(engine)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        changed = {scope for (scope, identity), version in versions().items() if before.get((scope, identity)) != version}
        if kind == "copy_checkpoint":
            # The second live sample changes the rate but not the alert state.
            assert changed == {expected, "ui/operations", "ui/observability", "ui/source-report"}
        else:
            assert changed == ({expected, "ui/operational-alerts", "ui/operations", "ui/observability"} if kind == "transfer" else {expected})
        assert not any(sql.startswith(("insert", "update", "delete")) and table in sql
                       for sql in statements for table in ("console_inventory_live", "console_inventory_members", "console_read_source_history"))
    # An actual state/evidence change still updates navigation and coverage.
    with factory() as session:
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "queue-0"))
        obj.state, obj.transferred_at = "TRANSFERRED", rm.now()
        session.commit()
    before = versions()
    settle(engine)
    assert versions()[("ui/source-summary", source)] != before[("ui/source-summary", source)]
